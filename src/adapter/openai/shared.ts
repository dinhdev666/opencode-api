/**
 * Helpers shared by the OpenAI-shaped surfaces.
 *
 * `/v1/chat/completions`, `/v1/completions`, `/v1/responses` and `/v1/models`
 * render the same error taxonomy, finish reason, usage arithmetic and
 * `x_opencode` extension. Keeping those wire rules together stops one surface
 * from drifting from another when a response field changes.
 */
import type { z } from "zod";
import { ApiError, toOpenAiError } from "../../errors.js";
import type { CollectedCompletion } from "../../upstream/completion.js";
import type { FinishReason, InternalMessage, Usage } from "../../types/internal.js";
import { openAiTokenTotals } from "../common/usage.js";

/**
 * Accounting the orchestrator reported before a terminal stream error.
 *
 * `usage` is the internal usage snapshot accumulated before the failure;
 * `cost` is the provider-reported spend for the steps that completed. Either
 * may be absent when the failure happened before anything was billed.
 */
export interface OpenAiErrorMetadata {
  usage?: Usage;
  /** Provider-reported spend accumulated before the failure, when positive. */
  cost?: number;
}

/**
 * The `x_opencode` extension carried beside the OpenAI `error` object on a
 * terminal chat/completions error frame (F-12).
 *
 * Chat and legacy completions have no `response.failed` object to attach
 * accounting to, so a mid-stream failure reports what was consumed before it
 * through this extension instead:
 *
 * - `usage`: the tokens consumed before the failure, in the same OpenAI shape
 *   as the buffered body's `usage` and the streamed usage chunk
 *   (`prompt_tokens`, `completion_tokens`, `total_tokens`, plus the reasoning
 *   and cached-token details).
 * - `cost`: the provider-reported spend accumulated before the failure, omitted
 *   unless the orchestrator reported a positive value.
 *
 * The standard OpenAI `error` object (`{ message, type, code, param }`) is left
 * untouched, and no standard `usage`/`choices` field is added to the frame. The
 * extension is omitted entirely when neither a usage snapshot nor a positive
 * cost is known, so a failure without billed work keeps the bare `{ error }`
 * frame. A failure reported before the SSE head is committed stays a plain HTTP
 * error status with the standard OpenAI error body.
 */
export function openAiErrorExtension(metadata: OpenAiErrorMetadata = {}): Record<string, unknown> | undefined {
  const cost = completionCost(metadata);
  if (metadata.usage === undefined && cost === undefined) return undefined;
  return {
    ...(metadata.usage === undefined ? {} : { usage: openAiUsage(metadata.usage) }),
    ...(cost === undefined ? {} : { cost }),
  };
}

/**
 * Build an in-stream OpenAI error frame.
 *
 * Headers are already committed by the time a mid-stream failure happens, so the
 * rate-limit hint that would normally be a `retry-after` header is carried in the
 * frame itself as the non-standard `retry_after_ms` field.
 *
 * `metadata` adds the `x_opencode` extension described on
 * `openAiErrorExtension()`: `{ usage?, cost? }` with the tokens and spend
 * consumed before the failure. It is additive: the `error` object keeps its
 * standard OpenAI shape, and a failure without accounting produces exactly the
 * previous frame.
 */
export function openAiErrorFrame(error: ApiError, metadata: OpenAiErrorMetadata = {}): Record<string, unknown> {
  const body = toOpenAiError(error) as unknown as Record<string, unknown>;
  if (error.retryAfterMs !== undefined && error.retryAfterMs > 0) {
    body["retry_after_ms"] = error.retryAfterMs;
  }
  const extension = openAiErrorExtension(metadata);
  if (extension !== undefined) body["x_opencode"] = extension;
  return body;
}

/**
 * Surrogate error for a turn the upstream ended with `finishReason: "error"`.
 *
 * The orchestrator does not carry the upstream error object on the terminal
 * `end` event, so every surface reports this stable `502 upstream_error`
 * surrogate. Without it a failed turn renders as a successful
 * `finish_reason: "stop"` (or an SSE stream that ends with `[DONE]`), which
 * callers treat as a completed answer.
 */
export function failedTurnError(): ApiError {
  return new ApiError(502, "upstream_error", "The upstream completion ended with an error.");
}

/** Render the first `zod` issue as the documented `400 invalid_request`. */
export function invalidRequestFromZod(error: z.ZodError): ApiError {
  const issue = error.issues[0];
  if (issue === undefined) return ApiError.badRequest("Invalid request body.", { code: "invalid_request" });
  const path = issue.path.map((segment) => String(segment)).join(".");
  return ApiError.badRequest(path === "" ? issue.message : `${issue.message} (at ${path})`, {
    code: "invalid_request",
    param: path === "" ? undefined : path,
  });
}

/** Unix seconds, the unit OpenAI's `created`/`created_at` fields use. */
export function unixSeconds(): number {
  return Math.floor(Date.now() / 1000);
}

/**
 * Reject a request field the gateway accepts for compatibility but cannot honour.
 *
 * A 200 that silently drops what the caller asked for cannot be detected by the
 * client, so an unusable field is a `400 unsupported_parameter` — the same
 * policy `echo` follows on `/v1/completions`. Shared by the OpenAI surfaces so
 * chat, legacy completions and responses answer identically.
 *
 * Only fields that change the *shape* of the response are rejected here. The
 * generation knobs (`temperature`, `top_p`, `max_tokens`, the penalties, `seed`,
 * `logit_bias`) stay accepted and are reported through `x_opencode.unapplied`
 * instead: most SDK clients send them unconditionally, and a gateway that
 * answers 400 for `temperature` is not OpenAI-compatible in practice.
 */
export function rejectUnsupported(param: string, reason: string): never {
  throw ApiError.badRequest(`\`${param}\` is not supported: ${reason}.`, {
    code: "unsupported_parameter",
    param,
  });
}

/** True when `modalities` asks for text output only. */
function isTextOnlyModalities(modalities: readonly string[]): boolean {
  return modalities.length === 1 && modalities[0] === "text";
}

/**
 * Generation knobs the gateway records but cannot apply, in a stable order.
 *
 * OpenCode's agent loop owns the sampling parameters and the generation budget,
 * so these values never reach the model; they are echoed back through
 * `x_opencode.unapplied` instead of being silently dropped or rejected.
 * `service_tier` has no OpenCode equivalent either, and it is listed here for
 * the same reason: a caller that asks for a tier must be able to see that the
 * gateway did not select one.
 */
const UNAPPLIED_ORDER = [
  "temperature",
  "top_p",
  "presence_penalty",
  "frequency_penalty",
  "seed",
  "logit_bias",
  "max_tokens",
  "max_completion_tokens",
  "max_output_tokens",
  "service_tier",
] as const;

/**
 * Request fields that were supplied but could not be applied, in
 * `UNAPPLIED_ORDER`. Empty when the caller sent none of them.
 */
export function unappliedParameters(body: object): string[] {
  const record = body as Record<string, unknown>;
  return UNAPPLIED_ORDER.filter((param) => record[param] !== undefined);
}

/**
 * Reject every request field that would change the shape of the response but
 * cannot be honoured.
 *
 * - `logprobs` / `top_logprobs` cannot be produced at all.
 * - `modalities`, `audio`, `prediction` and `web_search_options` require
 *   provider features OpenCode does not expose.
 * - `store: true` would promise a response store the gateway does not have, and
 *   the legacy `functions` / `function_call` pair is superseded by `tools` /
 *   `tool_choice`.
 * - `best_of` and `suffix` cannot be emulated: the gateway produces exactly one
 *   completion and cannot insert a suffix in the prompt.
 *
 * `stop` is deliberately absent: it is honoured by `truncateAtStopSequences`.
 * The generation knobs are absent too: they are recorded and listed in
 * `x_opencode.unapplied` (see `unappliedParameters`).
 */
export function assertHonouredParameters(body: {
  logprobs?: unknown;
  top_logprobs?: unknown;
  modalities?: unknown;
  audio?: unknown;
  prediction?: unknown;
  store?: unknown;
  web_search_options?: unknown;
  functions?: unknown;
  function_call?: unknown;
  best_of?: unknown;
  suffix?: unknown;
}): void {
  if (body.top_logprobs !== undefined) {
    rejectUnsupported("top_logprobs", "the gateway cannot return token log probabilities");
  }
  // `logprobs: false` (and the legacy completions `logprobs: 0`) request nothing.
  if (body.logprobs !== undefined && body.logprobs !== false && body.logprobs !== 0) {
    rejectUnsupported("logprobs", "the gateway cannot return token log probabilities");
  }
  if (Array.isArray(body.modalities) && !isTextOnlyModalities(body.modalities as string[])) {
    rejectUnsupported("modalities", "this gateway returns text only");
  }
  if (body.audio !== undefined) rejectUnsupported("audio", "this gateway cannot return audio output");
  if (body.prediction !== undefined) {
    rejectUnsupported("prediction", "predicted outputs cannot be passed to the OpenCode runtime");
  }
  if (body.store === true) rejectUnsupported("store", "the gateway keeps no response store");
  if (body.web_search_options !== undefined) {
    rejectUnsupported("web_search_options", "the gateway cannot run provider-side web search");
  }
  if (Array.isArray(body.functions) && body.functions.length > 0) {
    rejectUnsupported("functions", "legacy `functions` are not supported; declare `tools` instead");
  }
  if (body.function_call !== undefined && body.function_call !== "none") {
    rejectUnsupported("function_call", "legacy `function_call` is not supported; use `tool_choice` instead");
  }
  if (body.best_of !== undefined) {
    rejectUnsupported("best_of", "the gateway produces exactly one completion per request");
  }
  if (body.suffix !== undefined) {
    rejectUnsupported("suffix", "the OpenCode runtime cannot insert a suffix");
  }
}

/**
 * Reject media content parts on a role that cannot carry them.
 *
 * OpenAI chat messages only forward attachments for `role: "user"`; a `tool`
 * message's `content` is text-only, and `system` / `developer` / `assistant`
 * turns have no attachment slot either. The Responses adapter applies the same
 * rule to non-user input messages.
 */
export function assertMediaRole(
  role: InternalMessage["role"],
  mediaCount: number,
  param: string = "messages",
): void {
  if (mediaCount === 0 || role === "user") return;
  throw ApiError.badRequest(
    `Media content parts are only supported on \`user\` messages (received a \`${role}\` message).`,
    { code: "invalid_request", param },
  );
}

/** Both OpenAI completion surfaces produce one choice per request. */
export function assertSingleCompletion(n: number | undefined): void {
  if (n !== undefined && n !== 1) {
    throw ApiError.badRequest("Only `n: 1` is supported by this gateway.", {
      code: "invalid_request",
      param: "n",
    });
  }
}

/**
 * True when a normalised message carries something the upstream prompt can use.
 *
 * A message whose normalised form has no text, no attachment and no tool call is
 * dropped before the turn runs, so `content: ""`, `content: null` and
 * `content: []` cannot turn into an empty prompt answered 200. A
 * `role: "tool"` message keeps its `toolCallId` as content, because the
 * transcript has to pair it with the assistant call that produced it.
 */
export function hasRenderableContent(message: InternalMessage): boolean {
  return (
    message.text.trim().length > 0 ||
    (message.attachments?.length ?? 0) > 0 ||
    (message.toolCalls?.length ?? 0) > 0 ||
    message.toolCallId !== undefined
  );
}

const AUDIO_MIME_ALIASES: Readonly<Record<string, string>> = Object.assign(Object.create(null) as Record<string, string>, {
  wav: "audio/wav",
  wave: "audio/wav",
  mp3: "audio/mpeg",
  mpeg: "audio/mpeg",
  m4a: "audio/mp4",
  mp4: "audio/mp4",
  webm: "audio/webm",
  ogg: "audio/ogg",
  opus: "audio/ogg",
  flac: "audio/flac",
  aac: "audio/aac",
  pcm: "audio/pcm",
});

/**
 * OpenAI audio formats are short names (`wav`, `mp3`) or full MIME types.
 *
 * Shared by chat and Responses so `format: "mp3"` becomes `audio/mpeg` on both
 * surfaces instead of the non-IANA `audio/mp3` on one of them.
 */
export function audioMime(format: string | undefined): string {
  if (format === undefined || format.trim() === "") return "audio/wav";
  const token = format.trim().toLowerCase();
  if (token.includes("/")) return token;
  return AUDIO_MIME_ALIASES[token] ?? `audio/${token}`;
}

/**
 * Native OpenCode activity, exposed as a non-standard extension object.
 *
 * `unapplied` lists the generation knobs the caller supplied that the gateway
 * could not apply, in a stable order; the key is omitted when there are none, so
 * a request that sends no such field keeps exactly its previous payload shape.
 * `cost` is the spend the orchestrator accumulated for the turn and is omitted
 * the same way when no step reported one. `stop` is the normalised delimiter
 * list the adapter applied to the visible text, so a caller can see why the
 * answer is shorter than the upstream turn.
 */
export function openCodeExtension(
  collected: CollectedCompletion,
  unapplied: readonly string[] = [],
  stop: readonly string[] = [],
): Record<string, unknown> {
  const cost = completionCost(collected);
  return {
    session_id: collected.sessionId,
    agent: collected.agent,
    variant: collected.variant ?? null,
    reused_session: collected.reusedSession,
    interrupted: collected.finishReason === "cancelled",
    reasoning: { enabled: collected.reasoningEnabled, note: collected.note ?? null },
    native_tool_calls: collected.nativeTools,
    ...(collected.fallbackFrom === undefined ? {} : { fallback_from: collected.fallbackFrom }),
    ...(collected.fallbackAttempts === undefined ? {} : { fallback_attempts: collected.fallbackAttempts }),
    ...(cost === undefined ? {} : { cost }),
    ...(stop.length > 0 ? { stop: [...stop] } : {}),
    ...(unapplied.length > 0 ? { unapplied: [...unapplied] } : {}),
  };
}

/**
 * The per-turn spend the orchestrator reported, when there is one.
 *
 * `session.step.ended.cost` is optional upstream and the orchestrator omits the
 * field when no step reported a positive cost, so an absent or zero cost must
 * add nothing to a payload.
 */
export function completionCost(value: { cost?: number }): number | undefined {
  const cost = value.cost;
  return cost !== undefined && Number.isFinite(cost) && cost > 0 ? cost : undefined;
}

/**
 * The streamed twin of `openCodeExtension`.
 *
 * A streaming surface holds no `CollectedCompletion`, so the terminal frame
 * carries only the fields that are meaningful without one. The key is omitted
 * entirely when there is nothing to report, so a plain turn keeps exactly its
 * previous chunk shape.
 */
export function streamOpenCodeExtension(
  unapplied: readonly string[] = [],
  cost?: number,
  stop: readonly string[] = [],
  finishReason?: FinishReason,
  fallbackFrom?: string,
  fallbackAttempts?: number,
): Record<string, unknown> | undefined {
  const interrupted = finishReason === "cancelled";
  if (
    unapplied.length === 0 &&
    cost === undefined &&
    stop.length === 0 &&
    !interrupted &&
    fallbackFrom === undefined &&
    fallbackAttempts === undefined
  ) {
    return undefined;
  }
  return {
    ...(interrupted ? { interrupted: true } : {}),
    ...(fallbackFrom === undefined ? {} : { fallback_from: fallbackFrom }),
    ...(fallbackAttempts === undefined ? {} : { fallback_attempts: fallbackAttempts }),
    ...(cost === undefined ? {} : { cost }),
    ...(stop.length > 0 ? { stop: [...stop] } : {}),
    ...(unapplied.length > 0 ? { unapplied: [...unapplied] } : {}),
  };
}

/**
 * Map the internal usage onto OpenAI's shape.
 *
 * OpenAI counts thinking tokens inside `completion_tokens` (they are the
 * `reasoning_tokens` subset), so `completion = output + reasoning` and
 * `total = prompt + completion` always holds. `prompt_tokens` is the whole
 * prompt: the upstream reports `input` as the non-cached bucket only and carries
 * cache hits in `cache.read` / `cache.write`.
 */
export function openAiUsage(usage: Usage): Record<string, unknown> {
  const totals = openAiTokenTotals(usage);
  return {
    prompt_tokens: totals.promptTokens,
    completion_tokens: totals.completionTokens,
    total_tokens: totals.totalTokens,
    completion_tokens_details: { reasoning_tokens: usage.reasoningTokens },
    prompt_tokens_details: { cached_tokens: usage.cacheReadTokens },
  };
}

/** Map the internal finish reason onto the OpenAI wire value. */
export function mapFinishReason(reason: FinishReason): string {
  switch (reason) {
    case "length":
      return "length";
    case "tool_calls":
      return "tool_calls";
    case "content_filter":
      return "content_filter";
    case "stop":
    case "error":
    case "cancelled":
    default:
      return "stop";
  }
}
