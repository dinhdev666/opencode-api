/**
 * OpenAI-compatible legacy completions surface (`POST /v1/completions`).
 *
 * The endpoint predates chat completions: the caller sends a raw `prompt`
 * (string or an array of strings) and receives `text_completion` objects or an
 * SSE stream of `text_completion` chunks. Everything is normalised into a
 * single user turn and served by `ctx.completion`, exactly like the chat
 * surface; this module only translates wire formats.
 *
 * Only one completion per request is supported (`n` must be `1`), and `echo`
 * is rejected because the upstream prompt is rewritten before it reaches the
 * model.
 */
import { randomUUID } from "node:crypto";
import type { FastifyInstance, FastifyReply } from "fastify";
import { z } from "zod";
import { completionDeps, type AppContext } from "../../context.js";
import { ApiError, toApiError, toOpenAiError } from "../../errors.js";
import { createDisconnectSignal } from "../../http/disconnect.js";
import { SseWriter } from "../../http/sse.js";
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
  headerValue,
  mapFinishReason,
  normaliseNullFields,
  openAiUsage,
  openCodeExtension,
} from "./chat.js";

/** Metric label for this surface. */
const SURFACE = "openai.completions";

// --------------------------------------------------------------- validation ---

const completionRequestSchema = z.object({
  model: z.string().min(1),
  prompt: z.union([z.string(), z.array(z.string())]),
  // Only `1` is supported; an array `prompt` therefore maps to one user turn.
  n: z.number().optional(),
  stream: z.boolean().optional(),
  stream_options: z.object({ include_usage: z.boolean().optional() }).optional(),
  max_tokens: z.number().optional(),
  temperature: z.number().optional(),
  stop: z.union([z.string(), z.array(z.string())]).optional(),
  user: z.string().optional(),
  // Accepted for API compatibility and deliberately unsupported.
  echo: z.boolean().optional(),
});

type CompletionRequest = z.infer<typeof completionRequestSchema>;

/** Validate a legacy-completions body, treating `null` optionals as absent. */
function parseCompletionRequest(body: unknown): CompletionRequest {
  const parsed = completionRequestSchema.safeParse(normaliseNullFields(body));
  if (!parsed.success) throw invalidRequestFromZod(parsed.error);
  return parsed.data;
}

// ----------------------------------------------------------------- routes ---

export function registerOpenAiCompletionRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.post("/v1/completions", async (request, reply) => {
    const body = parseCompletionRequest(request.body);

    if (body.echo === true) {
      throw ApiError.badRequest("`echo` is not supported by this gateway.", {
        code: "unsupported_parameter",
        param: "echo",
      });
    }

    if (body.n !== undefined && body.n !== 1) {
      throw ApiError.badRequest("Only `n: 1` is supported by this gateway.", {
        code: "invalid_request",
        param: "n",
      });
    }

    // An array `prompt` is only supported for a single completion.
    if (Array.isArray(body.prompt) && body.n !== 1) {
      throw ApiError.badRequest("An array `prompt` requires `n: 1`.", {
        code: "invalid_request",
        param: "prompt",
      });
    }

    // Resolve before running so an unknown/disabled model fails with an HTTP
    // status even when the completion runner would only report it mid-stream.
    const resolved = await ctx.models.resolve(body.model);

    const abort = createDisconnectSignal(request, reply);
    try {
      const internal = buildRequest(body, resolved);
      const conversationKey = headerValue(request, "x-conversation-id");
      if (conversationKey !== undefined) internal.conversationKey = conversationKey;
      const agent = headerValue(request, "x-opencode-agent");
      if (agent !== undefined) internal.agent = agent;

      if (body.stream !== true) {
        const collected = await ctx.completion.collect(internal, completionDeps(ctx), {
          signal: abort.signal,
        });
        if (collected.finishReason === "error") throw failedTurnError();
        return reply.send(completionBody(collected));
      }

      await streamCompletion(ctx, internal, reply, {
        includeUsage: body.stream_options?.include_usage === true,
        signal: abort.signal,
      });
      return reply;
    } finally {
      abort.dispose();
    }
  });
}

// ------------------------------------------------------- request translation ---

function buildRequest(body: CompletionRequest, resolved: ResolvedModel): InternalRequest {
  const text = Array.isArray(body.prompt) ? body.prompt.join("\n") : body.prompt;
  const messages: InternalMessage[] = [{ role: "user", text }];

  const internal: InternalRequest = {
    surface: "openai.completions",
    model: resolved.canonical,
    messages,
    stream: body.stream === true,
    tools: [],
  };

  if (resolved.variant !== undefined) internal.variant = resolved.variant;
  if (typeof body.temperature === "number") internal.temperature = body.temperature;
  if (typeof body.max_tokens === "number") internal.maxTokens = body.max_tokens;

  const stop = normaliseStop(body.stop);
  if (stop !== undefined && stop.length > 0) internal.stop = stop;

  return internal;
}

function normaliseStop(stop: string | string[] | undefined): string[] | undefined {
  if (stop === undefined) return undefined;
  if (typeof stop === "string") return stop.length > 0 ? [stop] : [];
  return stop.filter((entry) => entry.length > 0);
}

// --------------------------------------------------------- non-streaming out ---

function completionBody(collected: CollectedCompletion): Record<string, unknown> {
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
    x_opencode: openCodeExtension(collected),
  };
}

// ------------------------------------------------------------- streaming out ---

interface StreamOptions {
  includeUsage: boolean;
  signal: AbortSignal;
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

  let writer: SseWriter | undefined;
  let startEmitted = false;
  let finishReason: FinishReason = "stop";
  let failure: ApiError | undefined;
  let usage: Usage = { ...EMPTY_USAGE };

  // Headers are sent lazily so that a failure before the first event is still
  // reported with a proper HTTP status instead of a 200 SSE body.
  const ensure = (): SseWriter => {
    if (writer === undefined) writer = new SseWriter(reply);
    if (!startEmitted) {
      startEmitted = true;
      writer.open();
    }
    return writer;
  };

  const chunk = (text: string, reason: string | null): Record<string, unknown> => ({
    ...base,
    choices: [{ text, index: 0, logprobs: null, finish_reason: reason }],
  });

  ctx.metrics.activeStreams.inc({ surface: SURFACE });
  try {
    for await (const event of ctx.completion.run(request, completionDeps(ctx), { signal: options.signal })) {
      switch (event.kind) {
        case "start":
          ensure();
          break;

        case "text_delta":
          ensure().send(chunk(event.text, null));
          break;

        case "usage":
          usage = event.usage;
          break;

        case "end":
          finishReason = event.finishReason;
          if (event.finishReason === "error") failure = failedTurnError();
          usage = event.usage;
          break;

        case "error":
          if (writer === undefined) throw event.error;
          writer.send(openAiErrorFrame(event.error));
          return;

        default:
          // Reasoning deltas, tool calls and native tool activity have no
          // representation in the legacy completions wire format.
          break;
      }
    }

    // A turn the upstream ended with `error` is a failure, not a completion:
    // route it through the same paths as `kind: "error"` so the caller gets a
    // real HTTP status when nothing was sent yet, an in-band error frame once
    // the head is committed, and never a finish chunk or `[DONE]`.
    if (failure !== undefined) throw failure;

    const active = ensure();
    active.send(chunk("", mapFinishReason(finishReason)));
    if (options.includeUsage) {
      active.send({ ...base, choices: [], usage: openAiUsage(usage) });
    }
    active.send("[DONE]");
  } catch (error) {
    const apiError = toApiError(error, "The completion stream failed.");
    if (writer === undefined) throw apiError;
    writer.send(openAiErrorFrame(apiError));
  } finally {
    writer?.close();
    ctx.metrics.activeStreams.dec({ surface: SURFACE });
  }
}

// ------------------------------------------------------------------ helpers ---

/**
 * Surrogate error for a turn the upstream ended with `finishReason: "error"`.
 *
 * The orchestrator does not carry the upstream error object on the terminal
 * `end` event, so every surface reports this stable `502 upstream_error`
 * surrogate — `/v1/responses` already does. Without it a failed turn renders as
 * a successful `finish_reason: "stop"` (or an SSE stream that ends with
 * `[DONE]`), which callers treat as a completed answer.
 */
function failedTurnError(): ApiError {
  return new ApiError(502, "upstream_error", "The upstream completion ended with an error.");
}

/**
 * Build an in-stream OpenAI error frame.
 *
 * Headers are already committed by the time a mid-stream failure happens, so the
 * rate-limit hint that would normally be a `retry-after` header is carried in the
 * frame itself as the non-standard `retry_after_ms` field.
 */
function openAiErrorFrame(error: ApiError): Record<string, unknown> {
  const body = toOpenAiError(error) as unknown as Record<string, unknown>;
  if (error.retryAfterMs !== undefined && error.retryAfterMs > 0) {
    body["retry_after_ms"] = error.retryAfterMs;
  }
  return body;
}

function invalidRequestFromZod(error: z.ZodError): ApiError {
  const issue = error.issues[0];
  if (issue === undefined) return ApiError.badRequest("Invalid request body.", { code: "invalid_request" });
  const path = issue.path.map((segment) => String(segment)).join(".");
  return ApiError.badRequest(path === "" ? issue.message : `${issue.message} (at ${path})`, {
    code: "invalid_request",
    param: path === "" ? undefined : path,
  });
}

function unixSeconds(): number {
  return Math.floor(Date.now() / 1000);
}