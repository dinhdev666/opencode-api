# OpenCode API — HTTP API reference

The gateway exposes nine model-facing endpoints under a single origin (ten
route spellings: the model lookup has both an `{id}` and a wildcard form, and
`/v1/responses` has both the run and the `input_tokens` estimate). The default
listen address is `http://127.0.0.1:20123`.
| Method | Path | Compatibility |
| --- | --- | --- |
| `POST` | `/v1/chat/completions` | OpenAI Chat Completions |
| `POST` | `/v1/responses` | OpenAI Responses |
| `POST` | `/v1/responses/input_tokens` | OpenAI Responses input-token estimate |
| `POST` | `/v1/completions` | OpenAI legacy Completions |
| `POST` | `/v1/messages` | Anthropic Messages |
| `POST` | `/v1/messages/count_tokens` | Anthropic token counting |
| `POST` | `/v1/embeddings` | OpenAI Embeddings (always `501`) |
| `GET` | `/v1/models` | OpenAI Models |
| `GET` | `/v1/models/{id}` | OpenAI Models, by bare id or alias |
| `GET` | `/v1/models/*` | OpenAI Models, by `provider/model` (the slash is a path separator, so this form needs the wildcard route) |

Everything else (`/health`, `/ready`, `/healthz`, `/metrics`, `/admin/*`, `/`) is
operational; it is summarised at the end of this document and in the README.

## Extensions

| Name | Kind | Meaning |
| --- | --- | --- |
| `x_opencode` | response field | Non-standard object carried by every buffered completion payload and by the `response` object of the `/v1/responses` SSE events (`response.created`, `response.in_progress`, `response.completed`, `response.incomplete`, `response.failed`): `session_id`, `agent`, `variant`, `reused_session`, `interrupted`, and `native_tool_calls` (an array on the OpenAI surfaces, a count on the Anthropic surface) plus `reasoning: {enabled, note}` on the two OpenAI completion surfaces (`/v1/chat/completions`, `/v1/completions`) and `reasoning: {requested, enabled, effort?, note?}` on `/v1/messages`. `unapplied` (array) names the generation knobs the request supplied that the gateway recorded but could not apply, in the fixed order `temperature, top_p, presence_penalty, frequency_penalty, seed, logit_bias, max_tokens, max_completion_tokens, max_output_tokens, service_tier`; the key is omitted when none were supplied. `cost` (number) is the spend the upstream provider reported for the turn, summed over its steps, and is omitted when no step reported a positive value. `fallback_from` and `fallback_attempts` are added when an opt-in pre-output fallback model answered instead of the requested model. `interrupted` is `true` on a cancelled turn (the orchestrator gave up on it), `false` otherwise. The two OpenAI streamed sequences carry `x_opencode` on their **terminal chunk only** (the finish/usage chunk, or the closing `response.completed` / `response.incomplete` / `response.failed` object), and the Anthropic streamed sequence carries it on `message_start` (the ignored knobs) and on `message_delta` (the ignored knobs, the provider cost and `interrupted`), because the stop reason alone cannot express an interruption. |
| `x-conversation-id` | request header | Explicit sticky-session key. Requests carrying the same value reuse the same upstream OpenCode session only while the model, agent, variant, tool set, permission profile and message prefix all still match. |
| `x-opencode-agent` | request header | Run this request with a specific OpenCode agent instead of `OPENCODE_AGENT`. |
| `x-request-id` | request/response header | Caller-supplied correlation id, echoed on every response (JSON and SSE). Accepted when it matches `[A-Za-z0-9._:-]{1,128}`; anything else is replaced by a generated id. The same value is used as the request id in the gateway logs. |
| `Idempotency-Key` | request header | Optional on the four model-executing POST routes (`/v1/chat/completions`, `/v1/responses`, `/v1/completions`, `/v1/messages`). Must match `[A-Za-z0-9._:-]{1,128}`. Scoped per caller credential fingerprint + route + key. Same key + same body replays the completed JSON or SSE response (including terminal errors) with `idempotency-replayed: true`, keeping original payload ids but the current `x-request-id`; same key + a different body returns `409 idempotency_key_reused`. Concurrent duplicates wait for the original; a disconnect/abandonment or response over 2 MiB releases the key. Entries live in memory for 10 minutes (max 1,000, 64 MiB total; past the cap new requests execute without capture). With `OPENCODE_IDEMPOTENCY_PATH` set, completed entries are also persisted atomically as bounded JSONL (fingerprint-scoped, mode 0600) and restored on restart; pending/oversized entries never persist, and the file holds cached response bodies, so protect it like data. Per replica; concurrent replicas sharing one path are last-writer-wins. |
| `reasoning_effort` | request field | Non-standard on `/v1/messages`: an OpenAI-style alias for `thinking`. Ignored when `thinking` is present. |
| `opencode.tool_call` | SSE event name | Native OpenCode tool activity (OpenAI chat surface only), emitted when `OPENCODE_EXPOSE_NATIVE_TOOLS=true`. Note that a request which declares `tools` runs with OpenCode's built-in actions denied (`OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS=true`, the default), so native activity is normally empty for bridged turns. |

Authentication is required on every endpoint in the table above. Send one of
`Authorization: Bearer <key>`, `x-api-key: <key>`,
`Authorization: Basic <base64(key:)>`. A bare value with no scheme
(`Authorization: <key>`) is rejected. The default key is **`sk-dummy-123`** when
`OPENCODE_API_KEYS` is not configured; set your own before exposing the gateway
(a non-loopback bind serves with that published key and reports it at boot).
Query-string keys (`?api_key=`) are deliberately **not** supported because request
URLs are logged. `/`, `/health`, `/ready` and `/healthz` are exempt (and `/metrics`
when `OPENCODE_METRICS_PUBLIC=true` and no `OPENCODE_METRICS_TOKEN` is configured;
a configured token is what re-authenticates the endpoint, and it is compared in
constant time).

When `OPENCODE_ADMIN_API_KEYS` is configured, `/admin/*` accepts only those keys;
a general API key answers `401` there. There is no handler at the bare `/admin`
path, so it answers `404` like any other unmatched route. The admin key tier is
scoped to `/admin/*`: an admin key is **not** accepted on the model routes, which
need a key from `OPENCODE_API_KEYS`. Failed authentication is
throttled per client address (at least 60 attempts per minute) and answers `429`
with a `retry-after` header once that budget is spent.
`OPENCODE_ADMIN_READONLY_API_KEYS` adds read-only admin credentials: they may
call `GET`/`HEAD` admin routes and answer `403 permission_error` on mutating
admin routes. Mutating admin operations emit a structured `admin mutation` log
line carrying `reqId`, route/target, actor fingerprint, status and error code
(never the raw key or headers).

> **Reading this reference.** Request fields are validated explicitly by the
> Rust surface adapters; unknown JSON fields are ignored, matching the permissive
> behaviour of the OpenAI and Anthropic servers. Every field listed below is one
> the adapters accept and validate, and the rows say exactly how each one behaves:
>
> * `stop` is honoured on `/v1/chat/completions` and `/v1/completions` (the
>   visible text is truncated at the first delimiter, on both the buffered and the
>   streamed path).
> * The generation knobs OpenCode's agent loop owns — `temperature`, `top_p`,
>   `presence_penalty`, `frequency_penalty`, `seed`, `logit_bias`, `max_tokens`,
>   `max_completion_tokens`, `max_output_tokens`, `service_tier` — are accepted
>   and recorded for client compatibility but cannot be applied. The OpenAI
>   surfaces name them in `x_opencode.unapplied` on the buffered body and on the
>   terminal chunk of a streamed response; `/v1/messages` names the knobs it
>   accepts and cannot apply (`temperature`, `top_p`, `max_tokens`,
>   `service_tier`) in the same field, so a caller can detect it instead of
>   guessing.
> * Token accounting is normalised per surface. `prompt_tokens` /
>   `input_tokens` on the OpenAI surfaces is the **whole** prompt: the upstream
>   reports cached input separately, and the gateway folds `cache_read` and
>   `cache_write` into it, with `prompt_tokens_details.cached_tokens` (or
>   `input_tokens_details.cached_tokens`) a subset that is never larger than the
>   prompt. `/v1/messages` keeps the Anthropic convention instead, where
>   `input_tokens` excludes `cache_read_input_tokens` and
>   `cache_creation_input_tokens`. Thinking tokens are a subset of
>   `completion_tokens` / `output_tokens` on every surface, so
>   `total_tokens` is always `prompt + completion`.
> * A field that would change the *shape* of the response and cannot be emulated
>   at all is rejected with `400 unsupported_parameter`, naming the field in
>   `param` (see the individual rows: `logprobs`/`top_logprobs`, non-text
>   `modalities`, `audio`, `prediction`, `store: true`, `web_search_options`, the
>   legacy `functions`/`function_call`, stateful Responses fields unless
>   `OPENCODE_RESPONSES_STATE=true`, non-empty
>   `include`, `best_of`, `suffix`, and any media `detail` other than `"auto"`).
>   A 400 with an empty `param` is a malformed body.
>
> A malformed body is rejected with `400 invalid_request_error` naming the
> offending field in `param`.

## 1. `POST /v1/chat/completions`

### Request

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `model` | string | — | Required. `provider/model`, bare model id, optional `#variant` suffix. The model is resolved **before** the response starts, so an unknown or disabled model always yields a JSON `404`/`400`, never a broken stream. |
| `messages` | array | — | Required, at least one. Roles `system`, `developer`, `user`, `assistant`, `tool`. A message that carries no text, no media and no tool call (nor a `tool_call_id`) is dropped, and a request whose messages all drop that way is `400 invalid_request` with `param: "messages"` rather than an empty prompt answered `200`. |
| `messages[].content` | string \| array \| null | — | String, or parts: `text`, `image_url`, `video_url`, `input_audio`, `file`, `document`. |
| `messages[].content[].image_url.url` | string | — | `data:` URI or `http(s)://` URL (remote URLs are fetched and inlined). A bare filesystem path is not accepted here. |
| `messages[].content[].video_url.url` | string | — | Same two forms. |
| `messages[].content[].input_audio` | `{data, format}` | — | `format` is `wav`, `mp3`, `m4a`, `mp4`, `webm`, `ogg`, `opus`, `flac`, `aac`, `pcm` or a full MIME type. |
| `messages[].content[].file` | `{filename?, file_data?, url?, mime_type?}` | — | `file_data` is base64 or a `data:` URI; `file_id` is rejected with `unsupported_file_reference`. |
| `messages[].content[].document` | object | — | Accepts `{url}`, `{data}`, `{path}` or an Anthropic-style nested `{source:{media_type,data}}`. |
| media parts on a non-`user` role | — | — | Rejected with `400 invalid_request` (`param: "messages"`). OpenAI only allows image/audio/file parts on a user message, and the gateway forwards the attachments of user turns only, so accepting one would download and then silently drop the input. |
| `messages[].tool_calls` | array | — | Assistant tool calls echoed back by the client. |
| `messages[].tool_call_id` | string | — | Required on `role: "tool"` messages. |
| `messages[].name` | string | — | Optional tool name on `role: "tool"`. |
| `stream` | boolean | `false` | Emit SSE frames instead of one JSON body. |
| `stream_options.include_usage` | boolean | `false` | Append a usage-only chunk (with `choices: []`) before `[DONE]`. Every chunk before it then also carries `usage: null`, as the OpenAI contract requires. |
| `tools` | array | *(none)* | OpenAI declarations `{type:"function",function:{name,description,parameters,strict?}}`. Bridged through the prompt. `function.strict: true` promises server-enforced schema conformance the gateway cannot give and is rejected with `400 unsupported_parameter` (`param: "tools.function.strict"`); `strict: false` is accepted. |
| `tool_choice` | `auto` \| `none` \| `required` \| `{type:"function",function:{name}}` | `auto` | Rendered into the bridge instructions. A value that fails this shape (for example `"bogus"`, or the Responses `{type:"function",name}` form) is rejected by the request schema as `400 invalid_request` (`param: "tool_choice"`), whereas `/v1/responses` reports the same input as `400 unsupported_parameter`. `400 invalid_request` (`param: "tool_choice"`) when it requires a tool but `tools` is absent or empty, or when it names a function the request never declared. |
| `reasoning_effort` | string | *(unset)* | `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max` plus aliases (`off`, `min`, `maximum`, ...). A non-empty value outside that set is `400 invalid_request` (`param: "reasoning_effort"`) instead of being silently folded into `medium`. |
| `reasoning.effort` | string | *(unset)* | Used when `reasoning_effort` is absent; an unrecognised non-empty value is `400 invalid_request` with `param: "reasoning.effort"`. |
| `max_tokens` / `max_completion_tokens` | number | *(unset)* | `max_completion_tokens` wins. Accepted and recorded, not enforced upstream: OpenCode's agent owns the generation budget. Listed in `x_opencode.unapplied` when supplied. |
| `temperature`, `top_p` | number | *(unset)* | Accepted and recorded, but not forwarded: OpenCode's agent loop owns the sampling parameters. Listed in `x_opencode.unapplied` when supplied. |
| `stop` | string \| string[] | *(unset)* | **Honoured on both paths**: the visible text is truncated at the first delimiter, empty strings are dropped. Bounded, because the streamed filter scans every declared delimiter on every delta: at most **16 entries**, each at most **256 characters**, **1024 characters** in total; past that the request is `400 invalid_request` with `param: "stop"`. Generation upstream is not interrupted, so `usage` counts the full turn and `finish_reason` stays `stop`. |
| `n` | number | `1` | **Only `1` is supported**; anything else returns `400 invalid_request`. |
| `user`, `metadata`, `service_tier` | — | — | Accepted; not forwarded and **not logged**. `metadata` is carried on the internal request so a future surface can use it, but nothing reads it today. `service_tier` is recorded and named in `x_opencode.unapplied` when supplied. |
| `parallel_tool_calls` | boolean | `true` | `false` makes the tool bridge ask the model for at most one bridged tool call per turn; `true`/absent allows several. |
| `response_format` | object | *(unset)* | `{"type":"text"}`, `{"type":"json_object"}` or `{"type":"json_schema","json_schema":{name,schema}}`. OpenCode cannot receive an output schema, so the requirement is rendered into the prompt (see "JSON output mode" below); it is a model contract, not a server-enforced one. `json_schema.strict: true` therefore promises a guarantee the gateway cannot give and is rejected with `400 unsupported_parameter` (`param: "response_format.json_schema.strict"`); `strict: false` is accepted. |
| `seed`, `logprobs`, `logit_bias`, `presence_penalty`, `frequency_penalty` | — | — | `seed`, `logit_bias`, `presence_penalty` and `frequency_penalty` are accepted and recorded, and named in `x_opencode.unapplied` when supplied. `logprobs`/`top_logprobs` are **rejected** with `400 unsupported_parameter` unless they are disabled (`logprobs: false`), because the gateway cannot produce token-level scores. |
| `best_of`, `suffix` | — | — | Rejected with `400 unsupported_parameter` naming the field, like `/v1/completions`: the gateway produces exactly one candidate and does not echo a suffix. An explicit `null` is treated as unset. |
| `messages[].content[].image_url.detail` | string | `auto` | Only `"auto"` is accepted; the gateway cannot downscale media, so any other value is `400 unsupported_parameter` with `param: "messages"`. |
| `top_logprobs`, `modalities`, `audio`, `prediction`, `store`, `web_search_options`, `functions`, `function_call` | — | — | Rejected with `400 unsupported_parameter` naming the field, because the gateway cannot produce the response shape they ask for. `store: false` and `function_call: "none"` are accepted as no-ops, and `modalities: ["text"]` is accepted. |

### Response (`stream: false`)

```json
{
  "id": "chatcmpl-3f1c9d2a4b5e4c0f8a7d6e5b4a3c2d1e",
  "object": "chat.completion",
  "created": 1764662000,
  "model": "opencode/deepseek-v4.1-flash-free",
  "choices": [
    {
      "index": 0,
      "message": {
        "role": "assistant",
        "content": "Hello! How can I help?",
        "refusal": null,
        "reasoning_content": "The user greeted me, so a short greeting is enough."
      },
      "finish_reason": "stop"
    }
  ],
  "usage": {
    "prompt_tokens": 12,
    "completion_tokens": 9,
    "total_tokens": 21,
    "completion_tokens_details": { "reasoning_tokens": 6 },
    "prompt_tokens_details": { "cached_tokens": 0 }
  },
  "x_opencode": {
    "session_id": "ses_01J...",
    "agent": "build",
    "variant": "high",
    "reused_session": false,
    "reasoning": { "enabled": true, "note": null },
    "native_tool_calls": []
  }
}
```

* `content` is `null` when the model produced only tool calls, matching OpenAI
  semantics; `tool_calls` is then present.
* `reasoning_content` is present only when reasoning was requested and surfaced.
  With `OPENCODE_REASONING_FIELD=both` an identical `reasoning` field is emitted
  alongside it (read from `Config.reasoningField`, so two gateways in one process
  cannot share the setting).
* `finish_reason` is `stop`, `length`, `tool_calls` or `content_filter`. A turn
  stopped by `OPENCODE_AGENT_MAX_STEPS` reports `length`: the budget is a
  gateway-imposed cut-off, not a completed answer, and it is counted as such in
  `completions_total`. A turn
  the upstream ended with `error` is a failure, not a completion: the buffered
  form answers `502 api_error` / `upstream_error`, and the streamed form ends
  with the error frame below instead of a finish chunk or `[DONE]`. A turn the
  upstream **interrupted** (provider-side cancellation, or the shared server
  cancelling the session) has no dedicated OpenAI finish reason and is therefore
  reported as `stop`; `completions_total` still counts it as
  `finish_reason="cancelled"`, and `/v1/messages` keeps the distinction as
  `stop_reason: "end_turn"` plus `x_opencode.interrupted: true`.
* `x_opencode.native_tool_calls` lists native OpenCode tool activity as
  `{id, name, status, input?, error?}` with `status` in `started`, `input`,
  `called`, `succeeded`, `failed`.

### Streaming (`stream: true`)

Headers: `content-type: text/event-stream; charset=utf-8`,
`cache-control: no-cache, no-transform`, `x-accel-buffering: no`. A
`: keep-alive` comment is written every 15 s (`OPENCODE_SSE_HEARTBEAT_MS`, clamped
to `1000`–`600000`; `0` disables it). Frames carry the SSE `data:` field
only — the discriminator is inside the JSON, exactly like OpenAI. Headers set by
the gateway itself (CORS, `x-request-id`) are part of the SSE head too.

```
data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[{"index":0,"delta":{"reasoning_content":"The user greeted me, "},"finish_reason":null}]}

data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[{"index":0,"delta":{"content":"Hello"},"finish_reason":null}]}

data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]
```

With `stream_options.include_usage: true` the usage chunk precedes `[DONE]`:

```
data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[],"usage":{"prompt_tokens":12,"completion_tokens":9,"total_tokens":21,"completion_tokens_details":{"reasoning_tokens":6},"prompt_tokens_details":{"cached_tokens":0}}}

data: [DONE]
```

A bridged tool call is withheld from the text stream and appears as a
tool-call chunk with a monotonically increasing `index`:

```
data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_9a1b...","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Hanoi\"}"}}]},"finish_reason":null}]}

data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}

data: [DONE]
```

Native tool activity, when `OPENCODE_EXPOSE_NATIVE_TOOLS=true`, uses the named
event from `OPENCODE_NATIVE_TOOL_EVENT`:

```
event: opencode.tool_call
data: {"type":"opencode.tool_call","activity":{"id":"toolu_01J...","name":"read","status":"called","input":{"filePath":"/workspace/notes.md"}}}
```

The stream head is written lazily. A failure raised before the first frame is
reported with a real HTTP status; after that the status is already `200`, so
errors must be read from the final frame. A turn the upstream ends with `error`
is such a failure — the stream closes with the error frame below
(`code: "upstream_error"`, `message: "The upstream completion ended with an
error."`) and emits neither a finish chunk nor `[DONE]`:

```
data: {"error":{"message":"OpenCode did not finish the request in time.","type":"api_error","code":"timeout_error","param":null}}
data: {"error":{"message":"The upstream completion ended with an error.","type":"api_error","code":"upstream_error","param":null}}
```

When accounting exists for a failed turn, the terminal error frame carries the
non-standard extension `x_opencode: { usage, cost }` beside the unchanged
`error` object: `usage` is the OpenAI usage shape and `cost` is present only for
positive provider-reported spend. The extension is omitted when no usage or cost
was observed. Buffered chat/completions failures still use the documented plain
`502 upstream_error` body.

### Errors

```json
{
  "error": {
    "message": "Model 'gpt-9' was not found. Call GET /v1/models for the list of available models.",
    "type": "invalid_request_error",
    "code": "model_not_found",
    "param": "model"
  }
}
```

| Status | `type` | Typical `code` |
| --- | --- | --- |
| `400` | `invalid_request_error` | `invalid_request` (including a `tool_choice` that requires a tool but declares none), `model_disabled` (the model is disabled upstream **or** excluded by `OPENCODE_ALLOWED_MODELS`), `key_model_denied` (the caller's key policy excludes the requested model; `param: "model"`), `unsupported_modality`, `unsupported_file_reference`, `invalid_attachment`, `attachment_too_large`, `attachment_download_failed`, `local_files_disabled`, `attachment_not_found`, `attachment_path_forbidden`, `remote_media_disabled`, `private_media_blocked`, invalid `Idempotency-Key` (`param: "Idempotency-Key"`) |
| `401` | `invalid_request_error` | `authentication_error` |
| `403` | `invalid_request_error` | `permission_error` |
| `404` | `invalid_request_error` | `model_not_found` |
| `409` | `invalid_request_error` | `idempotency_key_reused` — same `Idempotency-Key` reused with a different request body |
| `413` | `invalid_request_error` | `FST_ERR_CTP_BODY_TOO_LARGE` — the body exceeded `OPENCODE_MAX_BODY_BYTES` |
| `415` | `invalid_request_error` | `FST_ERR_CTP_INVALID_MEDIA_TYPE` — the `Content-Type` is not JSON |
| `429` | `rate_limit_error` | `provider.free-limit`, `rate_limit_error`, `rate_limit_exceeded` (the gateway's own limiter; with `retry-after` header, in seconds; mid-stream the hint travels as `retry_after_ms` in the error frame instead), `key_concurrency_exceeded` (per-key concurrent model request cap), `key_budget_exceeded` (per-key token or cost budget exhausted; reset with `DELETE /admin/usage`), `operation_in_progress` (overlapping admin restart/reconnect) |
| `499` | `api_error` | `timeout_error` — client disconnected before the response started |
| `501` | `invalid_request_error` | `not_implemented_error` |
| `502` | `api_error` | `upstream_error`, `upstream_invalid_json` |
| `503` | `api_error` | `overloaded_error`, `upstream_unavailable`, `upstream_unreachable`, `upstream_unauthorized` (the upstream answered `401`/`403`: check `OPENCODE_SERVER_PASSWORD`), `event_stream_unavailable`, `event_stream_lost` (a mid-turn event-stream reconnect; the answer would have been incomplete), `gateway_draining` (explicit `/admin/drain` mode), `request_cancelled` (targeted `DELETE /admin/turns/{turnId}`) |
| `504` | `api_error` | `timeout_error`, `upstream_timeout` |
| `500` | `api_error` | `internal_error` — an unexpected gateway failure; the message never contains credentials |

`unsupported_parameter` is also a valid `400` code: it names, in `param`, a
request field the gateway cannot honour. See the policy in "Reading this
reference".

### curl

```bash
curl http://127.0.0.1:20123/v1/chat/completions \
  -H "Authorization: Bearer $OPENCODE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "opencode/deepseek-v4.1-flash-free",
    "messages": [{"role": "user", "content": "Say hello in one short sentence."}]
  }'
```

```bash
curl -N http://127.0.0.1:20123/v1/chat/completions \
  -H "Authorization: Bearer $OPENCODE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"opencode/deepseek-v4.1-flash-free","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"Count to five."}]}'
```

## 2. `POST /v1/responses`

OpenAI Responses-style surface. It shares model resolution, media handling,
reasoning mapping and tool bridging with the chat endpoint.

### Request

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `model` | string | — | Required and non-empty: `model: ""` is `400 invalid_request` with `param: "model"`. Same naming rules as chat. |
| `input` | string \| array | — | Required, and a non-empty string or array: `input: []` is `400 invalid_request` with `param: "input"` rather than an empty prompt. Items: `message` (`{role, content}`, `type` optional), `function_call`, `function_call_output`, `reasoning`, `item_reference`. Roles: `user`, `assistant`, `system`, `developer`. An item that carries no text, no media and no tool call is dropped, and an input whose items all drop that way (for example a lone `item_reference`) is `400 invalid_request` with `param: "input"`. |
| `input[].content` parts | — | — | `input_text`, `output_text`, `summary_text` (text is used), `refusal` (the refusal text is used), `input_image`, `input_file`, `input_audio`, `video_url`. |
| `instructions` | string | *(unset)* | Prepended as a `system` turn **and echoed** on the response object. |
| `stream` | boolean | `false` | Emit the typed SSE sequence. |
| `tools` | array | *(none)* | Flat function tools `{type:"function",name,description,parameters,strict?}`. `strict: true` is rejected with `400 unsupported_parameter` (`param: "tools.strict"`); `strict: false` is accepted. |
| `tool_choice` | `auto` \| `none` \| `required` \| `{type:"function",name}` | `auto` | Bridged into the prompt; echoed back as `auto`, `none`, `required` or `function:<name>`. Anything else (for example `"bogus"` or the `allowed_tools` form) is `400 unsupported_parameter` with `param: "tool_choice"` instead of being silently ignored, and the echo always reflects the validated value. `400 invalid_request` (`param: "tool_choice"`) when it requires a tool but `tools` is absent or empty, or when it names a function the request never declared. |
| `reasoning.effort` | string | *(unset)* | Same ladder as `reasoning_effort`; an unrecognised non-empty value is `400 invalid_request` with `param: "reasoning.effort"`. `reasoning.summary` is echoed only. |
| `max_output_tokens`, `temperature`, `top_p`, `metadata`, `truncation` | — | — | Accepted and echoed back. `truncation` is `"disabled"` (default, no history trimming) or `"auto"`: auto is a best-effort policy that drops the oldest complete input turns until the estimated prompt fits the model context minus an output reserve, always keeps the newest turn, and reports `x_opencode.dropped_input_items` (including `0`). `metadata` is not logged. `max_output_tokens`, `temperature` and `top_p` are named in `x_opencode.unapplied` when supplied. |
| `service_tier` | string | *(unset)* | Accepted and recorded but **not echoed**; named in `x_opencode.unapplied` when supplied. |
| `parallel_tool_calls` | boolean | `true` | Echoed; `false` makes the tool bridge ask for at most one bridged tool call per turn. |
| `previous_response_id` | string | *(unset)* | Rejected with `400 unsupported_parameter` unless `OPENCODE_RESPONSES_STATE=true`. When enabled, the referenced response must belong to the same caller fingerprint and is prepended to the new input; an unknown id answers `404 previous_response_not_found`. The successful response echoes the supplied id (or `null`). |
| `conversation` | string \| object | *(unset)* | Rejected unless `OPENCODE_RESPONSES_STATE=true`; accepts a non-empty string id or `{ "id": "<non-empty>" }`. The latest stored history for that caller/conversation is prepended to the new input. State is bounded in memory (1024 entries / 16 MiB encoded bytes), follows `OPENCODE_SESSION_TTL_MS`, is per replica, and is lost on restart. |
| `store` | boolean | `false` | `store: false` is accepted and echoed; `store: true` is rejected with `400 unsupported_parameter`. Gateway-local chaining is separate: when `OPENCODE_RESPONSES_STATE=true`, non-failed responses are stored in the bounded in-memory map regardless of this upstream-store flag. |
| `text` | object | *(unset)* | `format` is `{"type":"text"}`, `{"type":"json_object"}` or `{"type":"json_schema",name,schema}`. It is rendered into the prompt like the chat `response_format`; see "JSON output mode". The effective object is echoed as `text: {format, verbosity?}`, defaulting to `{format:{type:"text"}}`. `verbosity` is `low`, `medium` or `high`; it is a best-effort prompt instruction and is echoed. `strict: true` promises server-enforced conformance the gateway cannot give and is rejected with `400 unsupported_parameter` (`param: "text.format.strict"`). |
| `include`, `top_logprobs`, `modalities`, `audio`, `prediction`, `web_search_options`, `functions`, `function_call`, `seed`, `presence_penalty`, `frequency_penalty`, `logit_bias` | — | — | The generation knobs (`seed`, penalties, `logit_bias`) are accepted and recorded, and named in `x_opencode.unapplied` when supplied. Everything else in this row is rejected with `400 unsupported_parameter` naming the field: `include` must be empty, `logprobs`/`top_logprobs` cannot be produced, an audio modality cannot be answered, and the legacy `functions`/`function_call` shape is not emulated. `function_call: "none"`, `store: false`, `logprobs: false` and `include: []` are accepted as no-ops. |
| `input[].content[].detail` | string | `auto` | Only `"auto"` is accepted; the gateway cannot downscale media, so any other value is `400 unsupported_parameter` with `param: "input"`. |
| media parts on a non-`user` input message | — | — | Rejected with `400 invalid_request` (`param: "input"`). Media is accepted on a `user` message and inside a `function_call_output` (re-homed onto the enclosing user turn); any other role would have its media downloaded and then dropped, because only user turns carry attachments upstream. |

`item_reference` items are skipped (they point at stored responses the gateway
does not keep). `reasoning` items are accepted and ignored: a caller may resend a
previous response's `output` verbatim, but provider-side thinking state cannot be
replayed (same policy as `thinking`/`redacted_thinking` on `/v1/messages`).
`function_call` items become assistant tool calls;
`function_call_output` items become `role: "tool"` turns. An `input_file` part
accepts `file_data`/`file_url` (a `data:` URI in `file_url` is treated as the
inline payload it is); a part with neither is `400 invalid_request` naming
`input`, and a reference carrying only `file_id` is rejected with
`400 unsupported_file_reference` instead of being silently dropped.
Stateful chaining is opt-in because `OPENCODE_RESPONSES_STATE` defaults to
`false`, preserving the explicit `400` rejection above. `/v1/responses/input_tokens`
always requires the full input and rejects stateful fields.
A `function_call_output.output` may itself be an array of content parts: the text
parts become the tool turn, and `input_image`/`input_file`/`input_audio` parts
are resolved like any other media and attached to the enclosing user turn,
leaving a `[image: <mime>]` / `[document: <mime>]` marker in the tool text
(the same rule as an Anthropic `tool_result`).

### Response (`stream: false`)

```json
{
  "id": "resp_9f2c1d4b8a7e6f5c4d3b2a1908f7e6d5",
  "object": "response",
  "created_at": 1764662000,
  "status": "completed",
  "model": "opencode/deepseek-v4.1-flash-free",
  "output": [
    {
      "id": "rs_...",
      "type": "reasoning",
      "summary": [{ "type": "summary_text", "text": "The user greeted me." }],
      "content": [{ "type": "reasoning_text", "text": "The user greeted me." }]
    },
    {
      "id": "msg_...",
      "type": "message",
      "status": "completed",
      "role": "assistant",
      "content": [{ "type": "output_text", "text": "Hello! How can I help?", "annotations": [] }]
    }
  ],
  "output_text": "Hello! How can I help?",
  "usage": {
    "input_tokens": 12,
    "output_tokens": 9,
    "total_tokens": 21,
    "input_tokens_details": { "cached_tokens": 0 },
    "output_tokens_details": { "reasoning_tokens": 6 }
  },
  "parallel_tool_calls": true,
  "tool_choice": "auto",
  "tools": [],
  "temperature": null,
  "top_p": null,
  "text": { "format": { "type": "text" } },
  "reasoning": { "effort": null, "summary": null },
  "metadata": {},
  "incomplete_details": null,
  "error": null,
  "instructions": null,
  "max_output_tokens": null,
  "previous_response_id": null,
  "store": false,
  "truncation": "disabled",
  "x_opencode": {
    "session_id": "ses_01J...",
    "agent": "build",
    "variant": null,
    "reused_session": false,
    "native_tool_calls": []
  }
}
```

* `status` is `in_progress`, `completed`, `incomplete` when the upstream
  stopped because of the output-length limit, `cancelled` when the orchestrator
  gave up on the turn (the streamed path has no `response.cancelled` event, so it
  closes with `response.incomplete` and a `status: "cancelled"` payload), or
  `failed` when the turn ended with an upstream error. `incomplete_details` is then
  `{"reason":"max_output_tokens"}`; a failed response carries
  `error: {code, message}` and `output` keeps whatever was produced before the
  failure.
* The `reasoning` output item is emitted only when reasoning was surfaced; both
  `summary` and `content` carry the same text.
* `text` echoes the effective output contract as
  `{"format": {"type": "text"}}` when the request supplied none, plus
  `verbosity` when requested, so a client reading the typed response object can
  always see which contract was requested.
* When `truncation: "auto"` is requested, `x_opencode.dropped_input_items`
  reports how many input messages the best-effort trim removed (including `0`);
  the key is absent for `"disabled"`.
* Bridged tool calls are appended as output items in order:

  ```json
  {
    "id": "fc_...",
    "type": "function_call",
    "status": "completed",
    "call_id": "call_9a1b...",
    "name": "get_weather",
    "arguments": "{\"city\":\"Hanoi\"}"
  }
  ```

### Streaming (`stream: true`)

The Responses surface sets the SSE `event:` field and repeats the type inside
the JSON. `sequence_number` is a monotonically increasing counter.

```
event: response.created
data: {"type":"response.created","sequence_number":0,"response":{"id":"resp_...","object":"response","status":"in_progress","model":"opencode/deepseek-v4.1-flash-free","output":[],"x_opencode":{"session_id":"ses_...","agent":"build","variant":null,"reused_session":false,"native_tool_calls":[]}}}

event: response.in_progress
data: {"type":"response.in_progress","sequence_number":1,"response":{...}}

event: response.output_item.added
data: {"type":"response.output_item.added","sequence_number":2,"output_index":0,"item":{"id":"msg_...","type":"message","status":"in_progress","role":"assistant","content":[]}}

event: response.content_part.added
data: {"type":"response.content_part.added","sequence_number":3,"item_id":"msg_...","output_index":0,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}

event: response.output_text.delta
data: {"type":"response.output_text.delta","sequence_number":4,"item_id":"msg_...","output_index":0,"content_index":0,"delta":"Hello"}

event: response.output_text.done
data: {"type":"response.output_text.done","sequence_number":5,"item_id":"msg_...","output_index":0,"content_index":0,"text":"Hello! How can I help?"}

event: response.content_part.done
data: {"type":"response.content_part.done","sequence_number":6,"item_id":"msg_...","output_index":0,"content_index":0,"part":{"type":"output_text","text":"Hello! How can I help?","annotations":[]}}

event: response.output_item.done
data: {"type":"response.output_item.done","sequence_number":7,"output_index":0,"item":{"id":"msg_...","type":"message","status":"completed","role":"assistant","content":[{"type":"output_text","text":"Hello! How can I help?","annotations":[]}]}}

event: response.completed
data: {"type":"response.completed","sequence_number":8,"response":{"id":"resp_...","object":"response","status":"completed","model":"opencode/deepseek-v4.1-flash-free","output":[...],"output_text":"Hello! How can I help?","usage":{"input_tokens":12,"output_tokens":9,"total_tokens":21,"input_tokens_details":{"cached_tokens":0},"output_tokens_details":{"reasoning_tokens":6}},"x_opencode":{...}}}
```

* `response.created` and `response.in_progress` are the first two frames of a
  stream that starts at all. A failure known before the first event (for example
  an unavailable upstream event stream) is reported with a real HTTP status and a
  JSON error body, so no frame is written.
* Reasoning deltas use `response.reasoning_summary_part.added`,
  `response.reasoning_summary_text.delta`, `response.reasoning_summary_text.done`
  and `response.reasoning_summary_part.done`. The reasoning item is announced
  first, with `response.output_item.added` at `output_index: 0` and status
  `in_progress`, so every `output_index` a client sees is opened before its first
  delta; the closing item then appears as `response.output_item.done` with
  `output_index: 0` and status `completed`.
* The message item occupies `output_index: 1` when a reasoning item precedes it.
  Text that arrives only in the consolidated `text_end` event still gets its
  `output_item.added`/`content_part.added` pair **and** is delivered through the
  normal delta channel: the suffix the stream has not seen yet is emitted as
  `response.output_text.delta` before `response.output_text.done`, so a client
  that accumulates deltas and a client that reads `output_text` always agree.
  The same rule applies to `reasoning_end` with
  `response.reasoning_summary_text.delta`.
* Tool calls are emitted at the end of the stream as
  `response.output_item.added` (status `in_progress`), one
  `response.function_call_arguments.delta` carrying the whole argument string,
  `response.function_call_arguments.done`, then `response.output_item.done` with
  status `completed`.
* Every `response.output_item.done` frame is emitted in ascending `output_index`
  order, and the sequence of their `item.id` values equals
  `response.completed.response.output` exactly. A turn that produces text before
  its reasoning therefore announces the message at `output_index: 0` and the
  reasoning item at `output_index: 1`, and closes them in that order too: a
  client that assembles `output[]` from the `.done` frames sees the same array as
  one that reads the terminal object.
* A length-limited turn ends with `event: response.incomplete` instead of
  `response.completed`. So does a turn the provider filtered: the response object
  then reports `status: "incomplete"` with
  `incomplete_details: {"reason": "content_filter"}` (a length limit reports
  `{"reason": "max_output_tokens"}`), and the message item is closed with
  `status: "incomplete"`.
* A failed turn ends with a terminal `event: response.failed` carrying the final
  response object with `status: "failed"` and its `error` object. Its `usage` is
  `null` — not zeros — when the turn failed before producing output or any
  observed usage event (a turn that produced visible output keeps the
  zero-accounting extension used by the Node oracle). The
  flat `event: error` frame is also emitted for backwards compatibility:

  ```
  event: response.failed
  data: {"type":"response.failed","sequence_number":9,"response":{"id":"resp_...","object":"response","status":"failed","error":{"code":"upstream_error","message":"The upstream completion ended with an error."},"output":[...]}}

  event: error
  data: {"type":"error","code":"upstream_error","message":"OpenCode reported a failure.","param":null,"sequence_number":10}
  ```

### Errors

The OpenAI error shape (same table as `/v1/chat/completions`). Because `/v1/responses`
maps to the OpenAI shape, unlike `/v1/messages`, a bad body is
`400 {"error":{"type":"invalid_request_error", ...}}`.

### curl

```bash
curl http://127.0.0.1:20123/v1/responses \
  -H "Authorization: Bearer $OPENCODE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"opencode/deepseek-v4.1-flash-free","instructions":"Be concise.","input":"Say hello."}'
```

## 3. `POST /v1/responses/input_tokens`

Estimates the input size of a Responses request without running it — the OpenAI
counterpart of `POST /v1/messages/count_tokens`. The model is still resolved, so
an unknown model returns `404 model_not_found`. It shares the run endpoint's
schema, item validation, tool options and unsupported-field checks, so
non-renderable items, malformed media references, `tools.strict`,
`previous_response_id`, `store: true`, invalid reasoning effort and unsupported
text options answer the same `400` as `/v1/responses` without fetching media.

### Response

```json
{
  "object": "response.input_tokens",
  "input_tokens": 42,
  "x_opencode": { "estimated": true, "method": "mixed" }
}
```

The number is an **approximation** for the same reason `count_tokens` is:
OpenCode exposes no tokenizer endpoint. The estimate is built from the same
normalised prompt the run route sends — `instructions`, any verbosity
directive, renderable input turns, tool-bridge instructions and response format
— using one token per CJK character and `characters / 4` for the rest, never
less than `1`. Replayed `reasoning` items and `item_reference` entries are
dropped by the renderer and contribute nothing. `x_opencode.estimated` marks it
as an estimate.

Media parts are charged with a documented conservative heuristic without
fetching or decoding them: inline images pay `ceil(bytes / 750) + 85` (capped
at 8192), remote images 1024; inline textual documents pay `ceil(bytes / 4)` and
binary documents `ceil(bytes / 750)` (capped at 131072), remote files 4096;
audio pays `ceil(bytes / 750)` capped at 32768; video pays `ceil(bytes / 750)`
capped at 65536 (remote 16384). The attachment-count budget is mirrored; the
byte budget is not simulated. When media parts are declared, `x_opencode`
also carries `method: "mixed+media"` and
`breakdown: {prompt, image, document, audio, video, media, total}` where
`media` is the sum of the four modality buckets and `total === input_tokens`.

### Errors

The OpenAI error shape: `400 invalid_request` (a body that fails the shared
Responses schema/validation, with `param` naming the field), `400
unsupported_parameter`, and `404 model_not_found`.

### curl

```bash
curl http://127.0.0.1:20123/v1/responses/input_tokens \
  -H "Authorization: Bearer $OPENCODE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"opencode/deepseek-v4.1-flash-free","input":"Say hello."}'
```

## 4. `POST /v1/completions`

Legacy OpenAI Completions. The prompt is normalised into a single user turn and
served by the same orchestrator as the chat surface; the adapter only translates
the wire format. Use `/v1/chat/completions` for anything new.

### Request

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `model` | string | — | Required. `provider/model`, bare id, optional `#variant`; resolved before the response starts (unknown models → `404`). |
| `prompt` | string \| string[] | — | Required, and it must be non-empty: `""`, `[""]` and `[]` are `400 invalid_request` with `param: "prompt"` instead of billing the `Continue.` fallback. One element is accepted and becomes the user message; more than one is `400 unsupported_parameter` with `param: "prompt"`, because the gateway produces exactly one candidate and silently joining them would return a completion that matches none of the prompts. |
| `n` | number | `1` | Only `1` is supported; any other value is `400 invalid_request`. |
| `stream` | boolean | `false` | Emit `text_completion` SSE chunks terminated by `data: [DONE]`. |
| `stream_options.include_usage` | boolean | `false` | Adds a final usage-only chunk (`choices: []`); every chunk before it then also carries `usage: null`. |
| `max_tokens`, `temperature`, `top_p` | — | *(unset)* | Accepted and recorded; the OpenCode agent owns the generation budget and the sampling parameters, so they are not applied. All are named in `x_opencode.unapplied` when supplied. |
| `stop` | string \| string[] | *(unset)* | **Honoured on both paths**: the visible text is truncated at the first delimiter and `finish_reason` stays `stop`. Same caps as `/v1/chat/completions` (16 entries, 256 characters each, 1024 in total; `400 invalid_request` with `param: "stop"` past that). Generation upstream is not interrupted. |
| `presence_penalty`, `frequency_penalty`, `seed`, `logit_bias` | — | *(unset)* | Accepted and recorded, not applied; named in `x_opencode.unapplied` when supplied. |
| `service_tier`, `user` | string | — | Accepted and ignored (`user` correlation is done with `x-request-id`); `service_tier` is named in `x_opencode.unapplied` when supplied. |
| `echo` | boolean | `false` | `true` is rejected with `400 unsupported_parameter` (the prompt is rewritten before it reaches the model). |
| `suffix`, `best_of` | — | — | Rejected with `400 unsupported_parameter` naming the field. |
| `logprobs`, `top_logprobs` | — | — | Rejected with `400 unsupported_parameter` unless disabled (`logprobs: false` or `0`), because the gateway cannot produce token-level scores. |
| `modalities`, `audio`, `prediction`, `store: true`, `web_search_options`, `functions`, `function_call` | — | — | Rejected with `400 unsupported_parameter` naming the field; the legacy completion API cannot answer those shapes. `store: false` and `function_call: "none"` are accepted as no-ops. |

`x-conversation-id` works exactly as on `/v1/chat/completions`.

### Response (`stream: false`)

```json
{
  "id": "cmpl-3f1c9d2a4b5e4c0f8a7d6e5b",
  "object": "text_completion",
  "created": 1764662000,
  "model": "opencode/deepseek-v4.1-flash-free",
  "choices": [
    { "text": "Hello! How can I help?", "index": 0, "logprobs": null, "finish_reason": "stop" }
  ],
  "usage": {
    "prompt_tokens": 12,
    "completion_tokens": 9,
    "total_tokens": 21,
    "completion_tokens_details": { "reasoning_tokens": 6 },
    "prompt_tokens_details": { "cached_tokens": 0 }
  },
  "x_opencode": {
    "session_id": "ses_01J...",
    "agent": "build",
    "variant": null,
    "reused_session": false,
    "reasoning": { "enabled": false, "note": null },
    "native_tool_calls": []
  }
}
```

### Streaming (`stream: true`)

```
data: {"id":"cmpl-...","object":"text_completion","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[{"text":"Hello","index":0,"logprobs":null,"finish_reason":null}]}

data: {"id":"cmpl-...","object":"text_completion","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[{"text":"! How can I help?","index":0,"logprobs":null,"finish_reason":null}]}

data: {"id":"cmpl-...","object":"text_completion","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[{"text":"","index":0,"logprobs":null,"finish_reason":"stop"}]}

data: [DONE]
```

`finish_reason` is `stop`, `length` or `content_filter`; reasoning, tool calls and
native tool activity have no representation in this legacy wire format and are
not streamed. A turn the upstream ended with `error` answers `502 upstream_error`
(buffered) or closes the stream with the error frame and neither a finish chunk
nor `[DONE]` (streamed). Errors use the same OpenAI error shape and status table
as `/v1/chat/completions`.

### curl

```bash
curl http://127.0.0.1:20123/v1/completions \
  -H "Authorization: Bearer $OPENCODE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"opencode/deepseek-v4.1-flash-free","prompt":"Say hello in one short sentence."}'
```

## 5. `POST /v1/messages`

Anthropic Messages API.

### Request

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `model` | string | — | Required. Resolved before the response starts (unknown models → `404 not_found_error`). |
| `messages` | array | — | Required, at least one. Roles `user` and `assistant` only. A message whose content is an empty string or whose blocks carry no text, media or tool result is dropped, and a request whose messages all drop that way is `400 invalid_request` with `param: "messages"` rather than an empty prompt. |
| `messages[].content` | string \| array | — | Blocks: `text`, `image`, `document`, `audio`, `video`, `tool_use`, `tool_result`, `thinking`, `redacted_thinking`. |
| `image` block | `{source}` | — | `{type:"base64",media_type,data}` or `{type:"url",url}`. |
| `document` block | `{source, title?, context?}` | — | base64, url, `{type:"text",data}` for inline plain text, or `{type:"content",content}` for inline structured text blocks (`content` is a string or `[{type:"text",text}]`; joined with newlines). Inline text/content is folded into the prompt instead of being fetched; nested image blocks in a content source are rejected with `400`. |
| `audio` block (extension) | `{source:{type:"base64",media_type,data}}` | — | Non-standard; base64 sources only. |
| `video` block (extension) | `{source}` | — | Non-standard; base64 or url sources. |
| `tool_use` block | `{id,name,input}` | — | Assistant messages only; `input` is serialised to the argument string. |
| `tool_result` block | `{tool_use_id, content?, is_error?}` | — | User messages only. `content` is a string or `text`/`image`/`document` blocks. Inline-text documents are folded into the tool text; `image`/`document` bytes are resolved like any other media and attached to the enclosing user turn, leaving a `[image: <mime>]` / `[document: <mime>]` marker in the tool text (for a `url` source the marker names `<host><pathname>` — never the userinfo or the query string, which can carry a signed credential — and falls back to `[<type>]` when the URL is unparseable or not `http(s)`). `is_error: true` prefixes the tool text with `[tool error]`. |
| `thinking` / `redacted_thinking` blocks | — | — | Accepted for multi-turn replay compatibility and ignored: the gateway cannot store provider-side thinking state. |
| `max_tokens` | integer ≥ 1 | — | Required by the Anthropic schema and validated (zero and negative values are `400 invalid_request` with `param: "max_tokens"`); the upper bound is recorded but not enforced upstream (the OpenCode agent owns the generation budget), so a reply can exceed it. |
| `stop_sequences` | array of string | *(none)* | Honoured on this surface, on both paths: the visible text is truncated at the first match, `stop_reason` becomes `stop_sequence` and `stop_sequence` names the matched entry. Empty strings are dropped. Bounded, because the streamed filter scans every declared sequence on every delta: at most **16 entries**, each at most **256 characters**, **1024 characters** in total; past that the request is `400 invalid_request` with `param: "stop_sequences"`. Only assistant text is matched — never `thinking` output or tool arguments. Generation upstream is **not** interrupted, so `usage.output_tokens` still counts the whole turn and the sticky session is not disturbed. |
| `system` | string \| array | *(unset)* | Array form accepts `{type:"text",text}` blocks. Joined with blank lines. |
| `stream` | boolean | `false` | Emit the Anthropic SSE sequence. |
| `thinking` | object | *(unset)* | `{type:"enabled",budget_tokens}`, `{type:"adaptive"}` or `{type:"disabled"}`. `budget_tokens` must be an **integer ≥ 1**, and `type:"enabled"` without it is `400 invalid_request` with `param: "thinking.budget_tokens"`, matching the Anthropic contract. `adaptive` enables reasoning at `medium` unless an explicit `effort`/`budget_tokens` or `output_config.effort` refines it. (The non-standard `effort` key is accepted and mapped exactly like the top-level `reasoning_effort`, including the `400 invalid_request` with `param: "thinking.effort"` for a value outside the ladder; a request using only `effort` does not need a budget.) |
| `reasoning_effort` | string | *(unset)* | Extension: OpenAI-style alias for `thinking`. Ignored when `thinking` is present. An unrecognised non-empty value is `400 invalid_request` (`param: "reasoning_effort"`). |
| `output_config` | object | *(unset)* | `{effort?, format?}`. `effort` selects the thinking level exactly like `reasoning_effort` but only when `thinking` is absent (an unrecognised value is `400 invalid_request` with `param: "output_config.effort"`), and `format` (`{type:"text"}` \| `{type:"json_object"}` \| `{type:"json_schema",schema?}`) becomes the internal response format, rendered into the prompt like `response_format`. `null` is treated as unset. |
| `tools` | array | *(none)* | `{name,description,input_schema}`. Bridged through the prompt. |
| `tool_choice` | `{type:"auto"}` \| `{type:"any"}` \| `{type:"none"}` \| `{type:"tool",name}` | auto | `any` maps to a required call, `tool` to a named call. Any of `auto`, `any` and `tool` additionally accepts `disable_parallel_tool_use: true`, which caps the turn at one tool call. `400 invalid_request` (`param: "tool_choice"`) when it requires a tool but `tools` is absent or empty, or when a named tool was never declared. |
| `temperature`, `top_p`, `metadata.user_id` | — | *(unset)* | Accepted and recorded; not forwarded to the provider (the OpenCode agent owns sampling), and `metadata` is **not** logged. `temperature` and `top_p` are bounded to `[0, 1]` like the Anthropic API: a value outside the range answers `400 invalid_request_error`. |
| `top_k`, `service_tier`, `container`, `mcp_servers` | — | — | Accepted and ignored; `service_tier` is named in `x_opencode.unapplied` when supplied. |
| `cache_control` | object | — | Accepted on text/image/document/tool blocks and ignored. |

### Response (`stream: false`)

```json
{
  "id": "msg_3f1c9d2a4b5e4c0f8a7d6e5b",
  "type": "message",
  "role": "assistant",
  "model": "opencode/deepseek-v4.1-flash-free",
  "content": [
    { "type": "thinking", "thinking": "The user greeted me.", "signature": "b3BlbmNvZGUtYXBpOm1zZ18zZjFjOWQyYTRiNWU0YzBmOGE3ZDZlNWI=" },
    { "type": "text", "text": "Hello! How can I help?" }
  ],
  "stop_reason": "end_turn",
  "stop_sequence": null,
  "usage": {
    "input_tokens": 12,
    "output_tokens": 9,
    "cache_creation_input_tokens": 0,
    "cache_read_input_tokens": 0
  },
  "x_opencode": {
    "session_id": "ses_01J...",
    "agent": "build",
    "variant": "high",
    "reused_session": false,
    "native_tool_calls": 0
  }
}
```

* `stop_reason` in the final payload is `end_turn`, `max_tokens` (length limit),
  `tool_use` (tool calls were offered and produced), `refusal` (content filter) or
  `stop_sequence` (a `stop_sequences` entry matched); `message_start` carries
  `null` because the turn has not finished yet. `stop_sequence` names the matched
  entry, otherwise it is `null`. The identical filter runs on both paths, so the
  buffered and streamed text agree. Generation upstream is not stopped, so
  `usage.output_tokens` still reports every token the turn produced, which can
  exceed the visible (truncated) text.
* A `thinking` block is emitted only when reasoning was requested and surfaced.
  Its `signature` is `base64("opencode-api:<gateway message id>")` — a
  deterministic placeholder derived from the response id, not a cryptographic
  attestation. Both paths key it on the same gateway id (`message.id`), so a
  streamed turn and the buffered form of the same turn always agree; two separate
  requests are different messages and therefore sign differently.
* `x_opencode.native_tool_calls` is a **count** on this surface.
* A turn the upstream reports as failed is **not** a normal response: a buffered
  request answers `502 api_error` with the Anthropic error body, and a streamed
  turn ends with an `error` event (`api_error`) instead of
  `message_delta`/`message_stop`, so a partial answer is never presented as a
  completed one.
* A turn the upstream reports as cancelled keeps `stop_reason: "end_turn"` but
  sets `x_opencode.interrupted: true`; the streamed form carries
  `x_opencode: {"interrupted": true}` on the final `message_delta`.
* `x_opencode.unapplied` lists the generation knobs this surface accepts and
  cannot apply (`temperature`, `top_p`, `max_tokens`, `service_tier`; the order is
  fixed and the key is omitted when none were supplied). `max_tokens` is required
  by the Anthropic API, so it appears on almost every response. The streamed form
  carries the list on `message_start` and on the closing `message_delta`.
* `x_opencode.cost` is the spend the upstream provider reported for the turn,
  summed over its agent steps; the key is omitted when no step reported a positive
  value. The streamed form carries it on the closing `message_delta`.
* `x_opencode.reasoning` reports what happened to the caller's `thinking` request:
  `{requested, enabled}` always, plus `effort` (the effective thinking-effort
  variant) and `note` (why reasoning is off) when the orchestrator supplied them.
  A model with no thinking-effort variants, a deployment that disabled reasoning
  and an effort the model does not expose all produce `enabled: false`, so a
  caller can tell those apart from a request whose thinking block was honoured.
  The streamed form carries it on the closing `message_delta`.
* Bridged tool calls become `tool_use` blocks `{type:"tool_use",id,name,input}`
  where `input` is the parsed arguments object (an empty object when the
  arguments are not a JSON object).
* An empty `content` array is possible if the model produced nothing.

### Streaming (`stream: true`)

```
event: message_start
data: {"type":"message_start","message":{"id":"msg_...","type":"message","role":"assistant","model":"opencode/deepseek-v4.1-flash-free","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":0,"output_tokens":0,"cache_creation_input_tokens":0,"cache_read_input_tokens":0}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"The user greeted me."}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"b3BlbmNvZGUtYXBpOm1zZ18zZjFjOWQyYTRiNWU0YzBmOGE3ZDZlNWI="}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: content_block_start
data: {"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Hello"}}

event: content_block_stop
data: {"type":"content_block_stop","index":1}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":9,"input_tokens":12,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}}

event: message_stop
data: {"type":"message_stop"}
```

Tool calls are emitted after the text blocks, each as its own block:

```
event: content_block_start
data: {"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"call_9a1b...","name":"get_weather","input":{}}}

event: content_block_delta
data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"city\":\"Hanoi\"}"}}

event: content_block_stop
data: {"type":"content_block_stop","index":2}
```

A tool-only turn has no text block on either path: the `tool_use` block opens at
index 0, or index 1 when a `thinking` block precedes it. No empty text block is
emitted, and a turn that produced nothing streams no content block at all.

`message_start.message.usage` always contains all four counters at zero:
`{"input_tokens": 0, "output_tokens": 0, "cache_creation_input_tokens": 0,
"cache_read_input_tokens": 0}`; the gateway learns usage only when the turn ends.
The authoritative totals — `input_tokens`, `output_tokens` (thinking tokens
included), `cache_creation_input_tokens` and `cache_read_input_tokens` — arrive
in the final `message_delta.usage`, so SDK cost accounting must read usage from
`message_delta`, not from `message_start`.

Errors after the stream starts are delivered as an `error` event, and a failure
raised before the first frame is reported with a real HTTP status. Whatever the
turn had already delivered is still real content: a block that was open is closed
with its `content_block_stop` (and any text the `stop_sequences` lookahead was
still holding is flushed as a final `text_delta`) **before** the `error` frame, so
the client can assemble the partial message. The `error` frame itself carries no
partial message.

```
event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: error
data: {"type":"error","error":{"type":"overloaded_error","message":"Model is unavailable"}}
```

Streamed block order follows arrival: each block opens at the index free when its
first delta arrives, so a turn that emits text before reasoning streams
`[text, thinking]`. The buffered `content` array is always ordered `thinking` →
`text` → `tool_use`, so the two paths agree for the usual reasoning-then-text turn
and a client that assembles `content[]` from a stream must not assume the buffered
order.

### Errors

Anthropic shape, selected by the request path (`/v1/messages*`):

```json
{
  "type": "error",
  "error": {
    "type": "invalid_request_error",
    "message": "Model 'gpt-9' was not found. Call GET /v1/models for the list of available models."
  }
}
```

| Status | `error.type` |
| --- | --- |
| `400` | `invalid_request_error` |
| `401` | `authentication_error` |
| `403` | `permission_error` |
| `404` | `not_found_error` |
| `413` | `invalid_request_error` (the body exceeded `OPENCODE_MAX_BODY_BYTES`) |
| `415` | `invalid_request_error` (the `Content-Type` is not JSON) |
| `429` | `rate_limit_error` (with `retry-after` header; mid-stream the hint travels as `retry_after_ms` in the error frame) |
| `502` | `api_error` |
| `503` | `overloaded_error` (including `event_stream_lost`, a mid-turn event-stream reconnect: the message says the answer may be incomplete) |
| `504` | `timeout_error` |

### curl

```bash
curl http://127.0.0.1:20123/v1/messages \
  -H "x-api-key: $OPENCODE_API_KEY" \
  -H "anthropic-version: 2023-06-01" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "opencode/deepseek-v4.1-flash-free",
    "max_tokens": 256,
    "messages": [{"role": "user", "content": "Say hello."}]
  }'
```

## 6. `POST /v1/messages/count_tokens`

Estimates the prompt size of a Messages request without running it. The body is
the same as `POST /v1/messages` except that `max_tokens` is optional. The model
is still resolved, so an unknown model returns `404`.

### Response

```json
{
  "input_tokens": 42,
  "x_opencode": { "estimated": true, "method": "mixed" }
}
```

`method` is `"mixed"`, or `"mixed+media"` when inline media was charged. When
media blocks are present, `x_opencode.breakdown` carries
`{prompt, image, document, audio, video, media, total}`: per-modality media
charges, their sum in `media`, and `total === input_tokens`.

The number is an **approximation**: OpenCode exposes no tokenizer endpoint.
The gateway estimates the text of the same prompt `render_prompt_sections()`
builds — through the shared `estimate_prompt_tokens()` / `estimate_tokens()`
helpers in `src/upstream/completion.rs` and `src/adapter/common/usage.rs`,
including tool-bridge instructions (with `disable_parallel_tool_use` reflected),
the response format and replayed transcript — using one token per CJK character and
`characters / 4` for the rest, never less than `1`. Each declared tool is
charged once inside the bridge instructions. Media blocks are not downloaded
for this endpoint: an admitted inline `base64` media block is charged
`ceil(decodedBytes / 750)` per modality (with the attachment-count budget
mirrored, so blocks past `OPENCODE_MAX_ATTACHMENTS` add no media tokens), while
a `url` block contributes only a short placeholder because its size is unknown.
Inline text documents (`source.type: "text"` or `"content"`) are folded into the
prompt as text and counted by the text estimator, not as a media breakdown.
The encoded shape of admitted media sources is validated even though no bytes
are decoded, so an empty payload, malformed percent escape, non-base64
alphabet, a length that cannot decode or a payload past
`OPENCODE_MAX_ATTACHMENT_BYTES` answers the same `400` (`invalid_attachment` /
`attachment_too_large`) `/v1/messages` would. `x_opencode.method` is
`"mixed+media"` when media tokens were charged and `"mixed"` otherwise; the
`x_opencode` object marks the value as an estimate.

### Errors

Anthropic shape, same status table as `/v1/messages`.

### curl

```bash
curl http://127.0.0.1:20123/v1/messages/count_tokens \
  -H "x-api-key: $OPENCODE_API_KEY" \
  -H "anthropic-version: 2023-06-01" \
  -H "Content-Type: application/json" \
  -d '{"model":"opencode/deepseek-v4.1-flash-free","messages":[{"role":"user","content":"Count these tokens."}]}'
```

## 7. `POST /v1/embeddings`

Always answers `501`, with no model resolution and no upstream call:

```json
{
  "error": {
    "message": "Embeddings are not supported: the OpenCode runtime does not expose an embedding model.",
    "type": "invalid_request_error",
    "code": "not_implemented_error",
    "param": null
  }
}
```

OpenCode's catalog contains chat/completion models only — there is no embedding
model to route to, and OpenCode offers no embeddings API. Answering `501`
explicitly (rather than a confusing `404`) tells clients to stop retrying and
keeps them from storing meaningless vectors. Point embedding workloads at a
dedicated provider.

```bash
curl -i http://127.0.0.1:20123/v1/embeddings \
  -H "Authorization: Bearer $OPENCODE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"text-embedding-3-small","input":"hello"}'
```

## 8. `GET /v1/models`

Returns every model the OpenCode server exposes, sorted by canonical id. The
non-OpenAI fields are gateway extensions placed next to the standard keys.

```json
{
  "object": "list",
  "data": [
    {
      "id": "opencode/deepseek-v4.1-flash-free",
      "object": "model",
      "created": 1792195200,
      "owned_by": "opencode",
      "name": "DeepSeek V4.1 Flash Free",
      "context_length": 200000,
      "max_output_tokens": 8192,
      "capabilities": {
        "tools": true,
        "input": ["text", "image"],
        "output": ["text"],
        "temperature": true
      },
      "reasoning": {
        "supported": true,
        "efforts": ["low", "high", "max"],
        "default_effort": "high"
      },
      "status": "active",
      "enabled": true
    }
  ]
}
```

* `reasoning.efforts` lists only the variants that parse as a known thinking
  effort, in ladder order (`minimal`, `low`, `medium`, `high`, `xhigh`, `max`).
  The implicit `default` variant and the `none` (thinking-disabled) variant are
  deliberately omitted. A model with no thinking-capable ladder reports
  `supported: false`, `efforts: []`, `default_effort: null`.
* `reasoning.default_effort` is the effort the gateway selects when a caller asks
  for reasoning without naming one (the nearest effort to `medium`, preferring
  the higher of two equidistant options).
* `created` is copied from the upstream `time.released` field — which OpenCode
  2.3.2 reports in **milliseconds**, not the seconds OpenAI specifies — falling
  back to the current Unix time in seconds when the field is missing or zero.
* The list is cached for `OPENCODE_MODEL_CACHE_TTL_MS` (default 5 min). Add
  `?refresh=true` to force a catalog reload (`GET /v1/models?refresh=true`).
* A cold `opencode serve` reports readiness before its providers are
  registered, so the first `/api/model` answer can be an empty list. The gateway
  retries briefly and **never caches an empty catalogue**, so the models appear as
  soon as the provider registers them instead of failing for the whole TTL.
* When `OPENCODE_ALLOWED_MODELS` is set, the listing is filtered to the models
  this deployment serves. An entry matches the canonical `provider/model` id, the
  bare id, or an alias that resolves to it; every variant of an allowed model is
  allowed. Unset means no filtering.

### curl

```bash
curl "http://127.0.0.1:20123/v1/models" -H "Authorization: Bearer $OPENCODE_API_KEY"
curl "http://127.0.0.1:20123/v1/models?refresh=true" -H "Authorization: Bearer $OPENCODE_API_KEY"
```

## 9. `GET /v1/models/{id}` and `GET /v1/models/*`

Returns one entry in exactly the same shape as a member of the list.

The id may be `provider/model`, a bare model id, an alias, or a `model#variant`
reference. Because model ids contain `/`, the two spellings are registered as
separate routes: `{id}` serves a bare id or an alias, and the wildcard `*` serves
the canonical `provider/model` form, which would otherwise be split into two path
segments. Both work without escaping:

```bash
curl http://127.0.0.1:20123/v1/models/opencode/deepseek-v4.1-flash-free \
  -H "Authorization: Bearer $OPENCODE_API_KEY"

curl http://127.0.0.1:20123/v1/models/deepseek-v4.1-flash-free \
  -H "Authorization: Bearer $OPENCODE_API_KEY"
```

Unknown ids return `404`. A model that exists upstream but is excluded by
`OPENCODE_ALLOWED_MODELS` is also `404` here, because the listing does not show it;
the completion surfaces answer `400 model_disabled` (`param: "model"`) for that
same model instead:

```json
{
  "error": {
    "message": "Model 'nope' was not found. Call GET /v1/models for the list of available models.",
    "type": "invalid_request_error",
    "code": "model_not_found",
    "param": "model"
  }
}
```

## Gateway root

`GET /` is unauthenticated and returns the endpoint index:

```json
{
  "service": "opencode-api",
  "version": "2.0.0",
  "endpoints": [
    "POST /v1/chat/completions",
    "POST /v1/responses",
    "POST /v1/responses/input_tokens",
    "POST /v1/completions",
    "POST /v1/messages",
    "POST /v1/messages/count_tokens",
    "GET  /v1/models",
    "GET  /v1/models/{id}",
    "GET  /v1/models/*",
    "POST /v1/embeddings",
    "GET  /health",
    "GET  /ready",
    "GET  /healthz",
    "GET  /metrics",
    "GET  /admin/status",
    "GET  /admin/config",
    "GET  /admin/models",
    "GET  /admin/events",
    "POST /admin/models/refresh",
    "DELETE /admin/turns",
    "DELETE /admin/turns/by-request/{requestId}",
    "GET  /admin/sessions",
    "DELETE /admin/sessions",
    "DELETE /admin/sessions/{key}",
    "POST /admin/upstream/restart",
    "POST /admin/events/reconnect",
    "POST /admin/drain",
    "POST /admin/resume",
    "GET  /admin/usage",
    "DELETE /admin/usage",
    "GET  /admin/turns",
    "DELETE /admin/turns/{turnId}"
  ]
}
```

## Operational endpoints

These are not model surfaces; they report or control gateway state.

| Method | Path | Auth | Response |
| --- | --- | --- | --- |
| `GET` | `/health` | public | `{status:"ok", service, version, uptimeSeconds, upstream:{ready, source}}` — liveness only, never calls upstream. |
| `GET` | `/ready` | public | `200 {status:"ready", ..., upstream:{ready,source,url,models,models_age_ms,event_stream}}` only when the gateway is not draining, an upstream endpoint is resolved **and** a model catalogue with at least one model is already cached **and** the started upstream event stream is connected (a stream that was never started, as in the unit-test harness, does not gate the probe); otherwise `503 {status:"unavailable", ..., upstream:{ready:false,...,event_stream,error}}` (draining reports `error: "gateway is draining"`). `models_age_ms` is how long ago the cached catalogue was fetched (`null` when none is cached), which is what tells a live list from one still inside its `OPENCODE_MODEL_CACHE_TTL_MS` retention window. Reads cached state only, so an anonymous probe cannot trigger upstream work. Force a refresh with `POST /admin/models/refresh`. |
| `GET` | `/healthz` | public | Minimal liveness alias `{status:"ok", service, version}`. |
| `GET` | `/metrics` | key or `OPENCODE_METRICS_TOKEN`, unless `OPENCODE_METRICS_PUBLIC=true` **and** no token is configured | Prometheus text exposition (`opencode_api_*`). `404 metrics_disabled` when `OPENCODE_METRICS_ENABLED=false`. |
| `GET` | `/admin/status` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Service version, uptime, `draining`/`drainingSince`, a config subset, upstream status (URL/pid/last error/`stderrTail` — the last 50 stderr lines of the supervised server, with any `server password` value redacted), catalogue counts and age (`models.cached`, `models.agents`, `models.fetchedAt`, `models.ageMs`), event-stream state (`eventStream.started`, `.connected`, `.reconnectDelayMs`, `.generation`) and session-cache counts (`entries` plus `serialisedCharacters`, the characters the one-pass conversation-prefix hashing has serialised since startup). |
| `GET` | `/admin/config` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | The effective configuration, with `auth.apiKeyCount`, `auth.adminKeyCount`, `auth.keyPolicyCount`, `auth.usingDefaultApiKey`, `auth.metricsTokenConfigured` and `upstream.passwordConfigured` instead of the secrets themselves. `host`/`port`, both body and drain budgets, `rateLimit.rpm`/`burst` (`burst` is the capacity actually enforced, i.e. `max(1, ceil(rpm / 6))` when `OPENCODE_RATE_LIMIT_BURST=0`), `trustProxy`, the upstream url/timeouts/log cap/restart cooldown, the agent settings, the media limits, the session settings and the reasoning defaults are included. `OPENCODE_KEY_POLICIES` targets are reported only as a count, never as keys or fingerprints. |
| `GET` | `/admin/models` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Read-only model diagnostics: `health` is the bounded per-model circuit-breaker snapshot (`checkedAt`, `defaultCooldownMs`, and entries with `model`, `state`, `healthy`, failure/success timestamps, `cooldownUntil`, `retryAfterMs`), and `cached` is the filtered catalogue or `null`. |
| `POST` | `/admin/models/refresh` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Forces a catalogue reload and returns `{refreshedAt, models, providers, agents}`. |
| `POST` | `/admin/models/health/reset` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Clears every tracked model circuit-breaker cooldown and returns `{reset:true, cleared:<count>, models:[<previous health entries>]}`. |
| `GET` | `/admin/events` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Read-only upstream event-stream diagnostics: `started`, `connected`, `generation`, `reconnectDelayMs`, last connected/frame/reconnect timestamps, `reconnectCount`, `frameCount`, and `droppedFrames` counts by reason. Never forces a reconnect. |
| `GET` | `/admin/sessions` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Every cached sticky session: key, session id, model, agent, variant, delivered/reused counts, `busy`, timestamps. |
| `DELETE` | `/admin/sessions` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Drops every cached session; returns `{cleared}`. |
| `DELETE` | `/admin/sessions/{key}` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Drops one conversation's cached session, using the `key` `GET /admin/sessions` reports. Returns `{key, cleared}` where `cleared` is `1` or `0`; idempotent, so an unknown key is `200 {cleared: 0}` rather than `404`. Use this instead of the collection delete when one caller's session is stale, so every other caller's next turn still reuses its own. |
| `POST` | `/admin/upstream/restart` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Invalidates the endpoint, stops the spawned server if there is one, and resolves a new one; returns `{url, source, pid}`. A second call inside `OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS` (5 s by default) answers `429 rate_limit_exceeded` with `retry-after`. |
| `POST` | `/admin/events/reconnect` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Forces a fresh upstream event-stream subscription (`stop()` then `start()`) without touching the upstream process, so a wedged hub is recoverable while other turns stay in flight; returns `{reconnected, generation, previousGeneration}`. Shares the `/admin/upstream/restart` cooldown and answers `429 rate_limit_exceeded` with `retry-after` inside it. |
| `POST` | `/admin/drain` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Idempotently enters drain mode; returns `{draining, since}` (`since` ISO timestamp or `null`). `/ready` becomes `503 gateway is draining`, new model-executing POSTs answer `503 gateway_draining` before body parsing, while in-flight turns, `/health`, `/healthz`, `/v1/models`, token-counting and admin routes remain available. |
| `POST` | `/admin/resume` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Leaves drain mode; returns `{draining:false, since:null}`. |
| `GET` | `/admin/usage` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Usage ledger since `startedAt`: `totals` (`turns`, `succeeded`, `failed`, `cancelled`, token classes including cache read/write, reported `cost`, `costReportedTurns`), `byModel` / `bySurface` / `byKey` breakdowns, and bounded `recent` entries. `byKey` uses non-reversible credential fingerprints or `anonymous`; no prompts, media, response text or raw keys are stored. `?windowMs=<positive integer>` recomputes totals/breakdowns from retained entries since that window and adds `window: {sinceMs, untilMs, windowMs, entries, retainedEntries, truncated}`; invalid values are `400 invalid_request` (`param: "windowMs"`). With `OPENCODE_USAGE_LEDGER_PATH`, history is restored from and appended to an atomic bounded JSONL file. Per replica; `DELETE /admin/usage` resets it. |
| `DELETE` | `/admin/usage` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Clears the in-memory and persisted usage ledger, returning `{reset:true, cleared:<lifetime turns>}`. This also refills any per-key token/cost budget, because policy admission reads the same totals. |
| `DELETE` | `/admin/usage/{key}` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Resets budget accounting for one caller fingerprint without deleting global ledger history; returns `{reset:true, key, cleared:<lifetime turns for that key>}`. Subsequent lifetime policy admission subtracts the baseline recorded at reset. Targeted resets are process-local (lost on restart), and rolling-window/targeted-window accounting uses the bounded retained usage ring (1024 entries); very old history beyond the ring is not represented. |
| `GET` | `/admin/turns` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Lists active completion turns: `turnId`, `requestId`, `surface`, `model`, `stream`, `sessionId`, `phase` (`preparing` or `running`), `startedAt`, `startedAtMs`, `cancelledByOperator`. `?requestId=<value>` filters to matching turns; repeated values answer `400 invalid_request` (`param: "requestId"`). |
| `DELETE` | `/admin/turns` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Aborts every active turn for operator maintenance and returns `{cancelled:<count>}`. |
| `DELETE` | `/admin/turns/by-request/{requestId}` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Aborts every active turn carrying the caller-supplied request id and returns `{requestId, cancelled:<count>}`; unknown ids are an idempotent `0`. |
| `DELETE` | `/admin/turns/{turnId}` | key (or `OPENCODE_ADMIN_API_KEYS` when configured) | Aborts only that turn's signal and returns `{turnId, cancelled}` (`false` for an unknown id, idempotent). Buffered requests answer `503 request_cancelled` before headers; streamed requests receive a surface-native terminal error frame with code `request_cancelled`. Other turns are unaffected. |

Mutating admin routes emit a structured `admin mutation` log line with the
request id, method/route, non-secret target, stable actor fingerprint, outcome,
HTTP status and error code when failed. Read-only admin routes do not emit that
audit line. `OPENCODE_ADMIN_READONLY_API_KEYS` keys can call read routes and
receive `403 permission_error` on mutations.

### OpenAPI and doctor

`opencode-api openapi` prints the OpenAPI 3.1 contract committed at
`docs/openapi.json`; tests compare the CLI output and file byte-for-value.
`opencode-api doctor` validates configuration, writable data/workspace paths,
`NODE_EXTRA_CA_CERTS`, and CLI discovery without starting the gateway or
contacting an explicit upstream.

When `OPENCODE_RATE_LIMIT_RPM` is non-zero every authenticated request is charged
against a per-key token bucket (with a separate bucket for `/admin/*`). A
rejected request answers `429` with `error.code: "rate_limit_exceeded"` and a
`retry-after` header in seconds. Failed authentication has its own always-on
bucket (at least 60 attempts per minute per client address) plus a much higher
global ceiling over every address, and also answers `429` once either is spent.
`/health`, `/ready`, `/healthz` and `/` are never rate limited (and reject a
request body with `400`, so nothing is buffered for an unauthenticated caller);
`/metrics` with a valid key or private access is charged to the same bucket as any other route, and an anonymous
public `/metrics` (`OPENCODE_METRICS_PUBLIC=true`, no `OPENCODE_METRICS_TOKEN`) is
charged to an always-on 60 rpm / burst 10 bucket even when
`OPENCODE_RATE_LIMIT_RPM=0`, so an anonymous scrape loop is throttled too.

`OPENCODE_BODY_TIMEOUT_MS` bounds how long a caller may take to send the request
body; a request that never finishes is disconnected. It does not apply to a
`stream: true` response, whose socket stays open for the whole turn.

### Metrics

`GET /metrics` exposes the `opencode_api_` series below (Prometheus text format;
`OPENCODE_METRICS_ENABLED=false` answers `404 metrics_disabled`).

| Series | Type | Labels |
| --- | --- | --- |
| `http_requests_total`, `http_request_duration_seconds` | counter, histogram | `method`, `route`, `status` |
| `upstream_requests_total` | counter | `operation`, `outcome` |
| `upstream_request_duration_seconds` | histogram | `operation` |
| `tokens_total` | counter | `model`, `direction` ∈ `input` \| `output` \| `reasoning` \| `cache_read` \| `cache_write` |
| `cost_total` | counter | `model` |
| `completions_total` | counter | `surface`, `model`, `stream`, `finish_reason`, `error_code` |
| `active_streams` | gauge | `surface` |
| `active_completions` | gauge | `surface`, `stream` — all in-flight completion turns, buffered and streamed |
| `time_to_first_token_seconds` | histogram | `surface`, `model`, `stream` — admission to first visible text/reasoning/tool content |
| `upstream_restarts_total` | counter | `reason` ∈ `initial` \| `stale` \| `invalidated` \| `restart` |
| `session_cache_entries` | gauge | `state` ∈ `entries` \| `busy` |
| `event_stream_connected` | gauge | — |
| `event_stream_reconnects_total` | counter | `reason` ∈ `idle` \| `ended` \| `rejected` |
| `event_frames_dropped_total` | counter | `reason` ∈ `no_session` \| `no_subscriber` \| `malformed` \| `stale` |
| `rate_limit_rejections_total` | counter | `scope` ∈ `api` \| `admin` \| `metrics` \| `auth` \| `auth_global` |
| `attachment_omissions_total` | counter | `reason` ∈ `count` (the attachment cap) \| `bytes` (the byte cap); counted when the request media budget drops a block before downloading it |
| `session_cache_lookups_total` | counter | `result` ∈ the store's own acquire reasons (`no-record`, `prefix-match`, `session-busy`, `model-or-agent-changed`, `permission-profile-changed`, `tool-set-changed`, `conversation-shrank`, `prefix-mismatch`, `cache-disabled`, `empty-conversation`, `forced-fresh`); one per turn |

`completions_total` counts **every** exit, including failures:
`finish_reason` stays within the documented finish reasons (`stop`, `length`,
`tool_calls`, `content_filter`, `error`, `cancelled`) and a failure adds the
gateway's own error code in `error_code` (empty on success) — so a lost event
stream is `finish_reason="error", error_code="event_stream_lost"`, never a
finish reason of its own.

## JSON output mode

OpenCode offers no per-request output-schema control: the client's tools cannot
be passed to it either, and function calling is bridged through the prompt for
the same reason. JSON output follows the same pattern.

* `/v1/chat/completions`: `response_format` with `{"type":"json_object"}` or
  `{"type":"json_schema","json_schema":{name,schema}}`.
* `/v1/responses`: `text.format` with `{"type":"json_object"}` or
  `{"type":"json_schema",name,schema}`.
* `/v1/messages`: `output_config.format` with `{"type":"json_object"}` or
  `{"type":"json_schema",schema}`.
* `{"type":"text"}` and an absent field leave the prompt unchanged.

The gateway appends a `# Response format` section to the prompt asking for a
single valid JSON value (plus the schema, when one was supplied) and no prose or
code fence. This is a **model contract, not a server-enforced one**: nothing
validates the reply, so a model that ignores the instruction can still return
prose. Validate the reply on the client when it matters.

## Streaming mechanics

* SSE payloads are UTF-8 JSON; a payload containing newlines is split across
  repeated `data:` lines, exactly as the OpenAI and Anthropic clients expect.
* A comment frame `: keep-alive` is sent every 15 s on every stream
  (`OPENCODE_SSE_HEARTBEAT_MS`, clamped to `1000`–`600000`; `0` disables it, and a
  value below `1000` other than `0` is clamped up). A slow reader is released
  after `OPENCODE_SSE_DRAIN_TIMEOUT_MS` (default `5000`, clamped to
  `0`–`600000`): the writer marks itself stalled, closes, drops later frames and
  destroys the socket instead of queueing frames nobody will read.
* The chat, legacy-completions, Responses and Anthropic surfaces all defer
  writing the response head until the first frame, so pre-flight failures
  (unknown model, bad body, disabled media) return a proper JSON error with an
  HTTP status on every surface. Once the first frame is out the status is `200`,
  and later failures arrive as an `error` frame (OpenAI chat/completions),
  `event: error` plus a terminal `response.failed` (Responses) or an `error`
  frame (Anthropic).
* The SSE head carries every header the gateway set on the reply (CORS,
  `x-request-id`), because the streaming response is written directly to the
  connection rather than through the JSON serialiser.
* The gateway already sends `x-accel-buffering: no`; use `curl -N` and disable
  any proxy buffering when testing.
* A client disconnect aborts the upstream turn: the gateway interrupts the
  OpenCode session, cancels any in-flight attachment download and releases the
  sticky session slot. Disconnects are detected from the response connection
  (`request.raw` `close` fires when the body has been read, not when the caller
  leaves). In non-streaming mode a cancelled request surfaces as `499`.
* Sessions are reused only when the client resends a conversation whose prefix
  matches what the upstream session already holds. Pass `x-conversation-id` to
  make the key explicit, or set `OPENCODE_SESSION_CACHE=false` to disable reuse.
