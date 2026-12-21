/**
 * OpenAI-compatible legacy completions surface (`POST /v1/completions`).
 *
 * The endpoint predates chat completions: the caller sends a raw `prompt`
 * (string or an array of strings) and receives `text_completion` objects or an
 * SSE stream of `text_completion` chunks. Everything is normalised into a
 * single user turn and served by `ctx.completion`, exactly like the chat
 * surface; this module only translates wire formats.
 *
 * Only one completion per request is supported (`n` must be `1`, and an array
 * `prompt` may hold exactly one element), and `echo` is rejected because the
 * upstream prompt is rewritten before it reaches the model.
 */
import { randomUUID } from "node:crypto";
import type { FastifyInstance, FastifyReply } from "fastify";
import { z } from "zod";
import { headerValue } from "../common/http.js";
import { stripNullFields } from "../common/request.js";
import { normaliseStopSequences, StopSequenceFilter, truncateAtStopSequences } from "../common/stop.js";
import { completionDeps, type AppContext } from "../../context.js";
import { requestKeyFingerprint } from "../../auth.js";
import { ApiError, toApiError } from "../../errors.js";
import { createDisconnectSignal } from "../../http/disconnect.js";
import { SseWriter, combineStreamSignal, sseWriterOptions } from "../../http/sse.js";
import {
  EMPTY_USAGE,
  type FinishReason,
  type InternalMessage,
  type InternalRequest,
  type Usage,
} from "../../types/internal.js";
import type { CollectedCompletion } from "../../upstream/completion.js";
import type { ResolvedModel } from "../../upstream/models.js";
import {
  assertHonouredParameters,
  assertSingleCompletion,
  completionCost,
  failedTurnError,
  invalidRequestFromZod,
  mapFinishReason,
  type OpenAiErrorMetadata,
  openAiErrorFrame,
  openAiUsage,
  openCodeExtension,
  streamOpenCodeExtension,
  unappliedParameters,
  unixSeconds,
} from "./shared.js";

/** Metric label for this surface. */
const SURFACE = "openai.completions";

/** Optional fields OpenAI SDKs commonly serialise as an explicit `null`. */
const NULLABLE_TOP_LEVEL_FIELDS: ReadonlySet<string> = new Set([
  "stream",
  "stream_options",
  "temperature",
  "top_p",
  "max_tokens",
  "stop",
  "n",
  "service_tier",
  "user",
  "presence_penalty",
  "frequency_penalty",
  "seed",
  "logit_bias",
  "echo",
  "logprobs",
  "top_logprobs",
  "best_of",
  "suffix",
  "modalities",
  "audio",
  "prediction",
  "store",
  "web_search_options",
  "functions",
  "function_call",
]);

// --------------------------------------------------------------- validation ---

const completionRequestSchema = z.object({
  model: z.string().min(1),
  prompt: z.union([z.string(), z.array(z.string())]),
  // Only `1` is supported; an array `prompt` therefore maps to one user turn.
  n: z.number().optional(),
  stream: z.boolean().optional(),
  stream_options: z.object({ include_usage: z.boolean().optional() }).optional(),
  // Generation knobs the OpenCode agent loop owns: accepted and recorded, then
  // reported through `x_opencode.unapplied` (see `chat.ts`).
  max_tokens: z.number().optional(),
  temperature: z.number().optional(),
  // Declared like the other OpenAI surfaces: without a schema entry zod
  // stripped `top_p`, so the only silent generation-knob drop left in the
  // gateway was on this surface.
  top_p: z.number().optional(),
  service_tier: z.string().optional(),
  stop: z.union([z.string(), z.array(z.string())]).optional(),
  user: z.string().optional(),
  // Generation knobs: accepted and recorded, reported through
  // `x_opencode.unapplied` because the OpenCode agent loop owns them.
  presence_penalty: z.unknown().optional(),
  frequency_penalty: z.unknown().optional(),
  seed: z.unknown().optional(),
  logit_bias: z.unknown().optional(),
  // Accepted for schema compatibility only; rejected with `unsupported_parameter`.
  echo: z.boolean().optional(),
  logprobs: z.union([z.boolean(), z.number()]).optional(),
  top_logprobs: z.number().optional(),
  best_of: z.number().optional(),
  suffix: z.string().optional(),
  // The same fields the other OpenAI surfaces reject, so all three answer the
  // same way for a field none of them can honour.
  modalities: z.array(z.string()).optional(),
  audio: z.unknown().optional(),
  prediction: z.unknown().optional(),
  store: z.boolean().optional(),
  web_search_options: z.unknown().optional(),
  functions: z.array(z.unknown()).optional(),
  function_call: z.union([z.string(), z.object({ name: z.string().min(1) }).passthrough()]).optional(),
});

type CompletionRequest = z.infer<typeof completionRequestSchema>;

/** Validate a legacy-completions body, treating `null` optionals as absent. */
function parseCompletionRequest(body: unknown): CompletionRequest {
  const parsed = completionRequestSchema.safeParse(stripNullFields(body, NULLABLE_TOP_LEVEL_FIELDS));
  if (!parsed.success) throw invalidRequestFromZod(parsed.error);
  return parsed.data;
}

// ----------------------------------------------------------------- routes ---

export function registerOpenAiCompletionRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.post("/v1/completions", async (request, reply) => {
    const body = parseCompletionRequest(request.body);
    assertHonouredParameters(body);
    // Generation knobs stay accepted: they are recorded on the internal request
    // and echoed back as `x_opencode.unapplied`.
    const unapplied = unappliedParameters(body);

    if (body.echo === true) {
      throw ApiError.badRequest("`echo` is not supported by this gateway.", {
        code: "unsupported_parameter",
        param: "echo",
      });
    }

    assertSingleCompletion(body.n);

    // An array `prompt` is only accepted when it holds exactly one element: the
    // gateway produces one completion per request (`n` must be 1), so a longer
    // array has no `index` a caller could map back to its own prompt. It used to
    // be joined with "\n" into one merged turn, which answered 200 while
    // returning something the caller never asked for.
    if (Array.isArray(body.prompt) && body.prompt.length > 1) {
      throw ApiError.badRequest(
        "An array `prompt` must contain exactly one element: this gateway produces one completion per request.",
        { code: "unsupported_parameter", param: "prompt" },
      );
    }

    // I-01: the prompt text and the stop list are pure inputs, so they are
    // normalised and validated before the model lookup. An empty prompt or an
    // oversized delimiter list used to fail only after the model was resolved
    // (and, for `stop`, inside `buildRequest()`).
    const promptText = promptTextOf(body.prompt);
    // A-01: the shared helper enforces the documented caps (`MAX_STOP_SEQUENCES`,
    // `MAX_STOP_SEQUENCE_LENGTH`, `MAX_STOP_SEQUENCE_CHARS`) with a `400
    // invalid_request` naming `stop`, so an unbounded delimiter list can no longer
    // make the streamed filter quadratic per delta. Empty entries keep their
    // historical meaning and are dropped rather than rejected.
    const stop = normaliseStopSequences(body.stop, "stop");

    // Resolve before running so an unknown/disabled model fails with an HTTP
    // status even when the completion runner would only report it mid-stream.
    const resolved = await ctx.models.resolve(body.model);

    const abort = createDisconnectSignal(request, reply);
    try {
      const internal = buildRequest(body, resolved, promptText, stop);
      const conversationKey = headerValue(request, "x-conversation-id");
      if (conversationKey !== undefined) internal.conversationKey = conversationKey;
      const agent = headerValue(request, "x-opencode-agent");
      if (agent !== undefined) internal.agent = agent;

      if (body.stream !== true) {
        const collected = await ctx.completion.collect(internal, completionDeps(ctx), {
          signal: abort.signal,
          requestId: request.id,
          keyFingerprint: requestKeyFingerprint(request),
        });
        if (collected.finishReason === "error") throw failedTurnError();
        // `stop` is enforced on the visible text only, exactly like the streamed
        // path; the upstream turn is not interrupted (same trade-off as the
        // Anthropic surface's `stop_sequences`).
        const text = truncateAtStopSequences(collected.text, internal.stop);
        return reply.send(completionBody({ ...collected, text }, unapplied, internal.stop ?? []));
      }

      await streamCompletion(ctx, internal, reply, {
        includeUsage: body.stream_options?.include_usage === true,
        signal: abort.signal,
        requestId: request.id,
        keyFingerprint: requestKeyFingerprint(request),
        unapplied,
        stop: internal.stop ?? [],
      });
      return reply;
    } finally {
      abort.dispose();
    }
  });
}

// ------------------------------------------------------- request translation ---

/**
 * Unwrap the caller's prompt into the single user turn this surface runs.
 *
 * The route already rejected an array with more than one element, so this only
 * unwraps a one-element array — it never merges prompts.
 */
function promptTextOf(prompt: CompletionRequest["prompt"]): string {
  const text = Array.isArray(prompt) ? (prompt[0] ?? "") : prompt;
  // An empty prompt used to reach the orchestrator, which substituted the literal
  // `"Continue."` and billed a turn the caller never asked for. Chat and
  // Responses reject the equivalent empty turn; the legacy surface now does too.
  if (text.trim().length === 0) {
    throw ApiError.badRequest("`prompt` must contain at least one non-empty string.", {
      code: "invalid_request",
      param: "prompt",
    });
  }
  return text;
}

function buildRequest(
  body: CompletionRequest,
  resolved: ResolvedModel,
  text: string,
  stop: string[],
): InternalRequest {
  const messages: InternalMessage[] = [{ role: "user", text }];

  const internal: InternalRequest = {
    surface: "openai.completions",
    model: resolved.canonical,
    messages,
    stream: body.stream === true,
    tools: [],
  };

  if (resolved.variant !== undefined) internal.variant = resolved.variant;
  // Accepted and recorded, but not forwarded: the OpenCode agent loop owns the
  // sampling parameters and the generation budget; `x_opencode.unapplied` names
  // every such field the caller supplied.
  if (typeof body.temperature === "number") internal.temperature = body.temperature;
  if (typeof body.top_p === "number") internal.topP = body.top_p;
  if (typeof body.max_tokens === "number") internal.maxTokens = body.max_tokens;
  if (typeof body.service_tier === "string") internal.serviceTier = body.service_tier;

  if (stop.length > 0) internal.stop = stop;

  return internal;
}

// --------------------------------------------------------- non-streaming out ---

function completionBody(
  collected: CollectedCompletion,
  unapplied: readonly string[] = [],
  stop: readonly string[] = [],
): Record<string, unknown> {
  return {
    id: `cmpl-${randomUUID().replace(/-/g, "")}`,
    object: "text_completion",
    created: unixSeconds(),
    model: collected.model,
    choices: [
      {
        text: collected.text,
        index: 0,
        logprobs: null,
        finish_reason: mapFinishReason(collected.finishReason),
      },
    ],
    usage: openAiUsage(collected.usage),
    x_opencode: openCodeExtension(collected, unapplied, stop),
  };
}

// ------------------------------------------------------------- streaming out ---

interface StreamOptions {
  includeUsage: boolean;
  signal: AbortSignal;
  requestId: string;
  keyFingerprint: string;
  /**
   * Generation knobs the caller supplied that the gateway could not apply; the
   * terminal chunk reports them through `x_opencode.unapplied` (P-16).
   */
  unapplied: readonly string[];
  /** Normalised `stop` delimiters the adapter applied, reported for diagnostics. */
  stop: readonly string[];
}

async function streamCompletion(
  ctx: AppContext,
  request: InternalRequest,
  reply: FastifyReply,
  options: StreamOptions,
): Promise<void> {
  const id = `cmpl-${randomUUID().replace(/-/g, "")}`;
  const created = unixSeconds();
  const base = { id, object: "text_completion", created, model: request.model };
  const stopFilter = new StopSequenceFilter(request.stop ?? []);

  const writer = new SseWriter(reply, sseWriterOptions(ctx.config));
  let startEmitted = false;
  let finishReason: FinishReason = "stop";
  let failure: ApiError | undefined;
  let usage: Usage = { ...EMPTY_USAGE };
  /** True once the turn reported a usage snapshot (F-12 accounting). */
  let sawUsage = false;
  // Per-turn spend, reported by the orchestrator on the terminal event (P-22).
  let cost: number | undefined;
  // Length of the visible text produced so far. It gates the "adopt a
  // consolidated `text_end` only when it is longer" rule below, exactly like
  // `collectCompletion()` and the other streamed surfaces.
  let textLength = 0;
  let fallbackFrom: string | undefined;
  let fallbackAttempts: number | undefined;

  // Headers are sent lazily so that a failure before the first event is still
  // reported with a proper HTTP status instead of a 200 SSE body. The writer
  // object exists from the start so its `closedSignal` can end the upstream turn
  // when the reader stops draining.
  const ensure = (): SseWriter => {
    if (!startEmitted) {
      startEmitted = true;
      writer.open();
    }
    return writer;
  };

  const runSignal = combineStreamSignal(options.signal, writer);

  const chunk = (text: string, reason: string | null): Record<string, unknown> => ({
    ...base,
    choices: [{ text, index: 0, logprobs: null, finish_reason: reason }],
    // With `include_usage` every chunk before the terminal one must still carry
    // `usage: null`, so a client can read the field unconditionally.
    ...(options.includeUsage ? { usage: null } : {}),
  });

  /**
   * Release the text the stop-delimiter lookahead still holds.
   *
   * The filter withholds a trailing window that no later delta can complete into
   * a delimiter yet, so on a failure the held tail is the only copy of the
   * completion's last characters. Flushing it through an ordinary content chunk
   * before the terminal error frame keeps the partial answer the caller was
   * already promised through the deltas (B-11).
   */
  const flushStopTail = (): void => {
    const tail = stopFilter.finish();
    if (tail.length > 0) ensure().send(chunk(tail, null));
  };

  /**
   * Accounting for the terminal error frame (F-12).
   *
   * The failure event's own snapshot wins; otherwise the last usage snapshot
   * observed on the stream (a `usage` event or an `end` event) is reported, and
   * the accumulated cost is reused when the failure carries none itself.
   */
  const errorMetadata = (event?: { usage?: Usage; cost?: number }): OpenAiErrorMetadata => {
    const metadataUsage = event?.usage ?? (sawUsage ? usage : undefined);
    const metadataCost = completionCost(event ?? {}) ?? cost;
    return {
      ...(metadataUsage === undefined ? {} : { usage: metadataUsage }),
      ...(metadataCost === undefined ? {} : { cost: metadataCost }),
    };
  };

  ctx.metrics.activeStreams.inc({ surface: SURFACE });
  try {
    for await (const event of ctx.completion.run(request, completionDeps(ctx), {
      signal: runSignal,
      requestId: options.requestId,
      keyFingerprint: options.keyFingerprint,
    })) {
      switch (event.kind) {
        case "start":
          fallbackFrom = event.fallbackFrom;
          fallbackAttempts = event.fallbackAttempts;
          ensure();
          break;

        case "text_delta": {
          // `push()` returns only the text released by this call: the filter
          // withholds the delta it just consumed, so an empty result means the
          // text is still held (a later call, or `finish()`, releases it) and no
          // frame is emitted — exactly like the chat surface.
          const text = stopFilter.push(event.text);
          textLength += event.text.length;
          if (text.length > 0) ensure().send(chunk(text, null));
          break;
        }

        case "text_end": {
          // The provider delivered the consolidated text instead of (or in
          // addition to) deltas. Adopt it only when it is longer than what the
          // deltas accumulated — the documented rule the buffered route and
          // `/v1/responses` already apply — and emit only the suffix the stream
          // has not produced yet.
          if (event.text.length <= textLength) break;
          const delta = event.text.slice(textLength);
          textLength = event.text.length;
          const text = stopFilter.push(delta);
          if (text.length > 0) ensure().send(chunk(text, null));
          break;
        }

        case "usage":
          usage = event.usage;
          sawUsage = true;
          break;

        case "end":
          finishReason = event.finishReason;
          if (event.finishReason === "error") failure = failedTurnError();
          usage = event.usage;
          sawUsage = true;
          cost = completionCost(event);
          break;

        case "error": {
          if (!startEmitted) throw event.error;
          // B-11: flush the stop-filter tail as a normal content chunk before
          // the terminal error frame, so a mid-stream failure does not drop the
          // last characters the lookahead was holding back.
          flushStopTail();
          // F-12: report the tokens and spend consumed before the failure in
          // `x_opencode`, beside the untouched OpenAI `error` object.
          writer.send(openAiErrorFrame(event.error, errorMetadata(event)));
          return;
        }

        default:
          // Reasoning deltas, tool calls and native tool activity have no
          // representation in the legacy completions wire format.
          break;
      }
      // Throttle the producer when the client is not reading: `send()` never
      // blocks, so without this wait a slow reader would grow the write queue
      // without bound (bounded by the writer's drain timeout).
      await writer.drain();
    }

    // Release the text the stop-delimiter lookahead held back. This runs before
    // the failure exit below: the filter withholds the delta it just consumed, so
    // on a turn that ends with `error` the held tail is the only copy of the
    // answer's last characters.
    flushStopTail();

    // A turn the upstream ended with `error` is a failure, not a completion:
    // route it through the same paths as `kind: "error"` so the caller gets a
    // real HTTP status when nothing was sent yet, an in-band error frame once
    // the head is committed, and never a finish chunk or `[DONE]`.
    if (failure !== undefined) throw failure;

    const active = ensure();
    const extension = streamOpenCodeExtension(
      options.unapplied,
      cost,
      options.stop,
      finishReason,
      fallbackFrom,
      fallbackAttempts,
    );
    // P-16/P-22: the terminal chunk names the ignored generation knobs and the
    // per-turn cost, exactly like the buffered body; a turn that has neither
    // keeps its previous frame shape.
    active.send({
      ...chunk("", mapFinishReason(finishReason)),
      ...(extension === undefined ? {} : { x_opencode: extension }),
    });
    if (options.includeUsage) {
      active.send({ ...base, choices: [], usage: openAiUsage(usage) });
    }
    active.send("[DONE]");
  } catch (error) {
    const apiError = toApiError(error, "The completion stream failed.");
    if (!startEmitted) throw apiError;
    // F-12: an errored turn's `end` event carries usage and cost; report them
    // on the terminal error frame through the same extension.
    writer.send(openAiErrorFrame(apiError, errorMetadata()));
  } finally {
    // Only a writer whose head was written may end the response: `close()` on an
    // unopened stream sends an implicit 200 and hides a pre-stream failure.
    if (startEmitted) writer.close();
    ctx.metrics.activeStreams.dec({ surface: SURFACE });
  }
}

// ------------------------------------------------------------------ helpers ---
