/**
 * OpenAI-compatible chat completions surface (`POST /v1/chat/completions`).
 *
 * The adapter validates the OpenAI request body, normalises it into an
 * `InternalRequest`, delegates to `ctx.completion`, and re-frames the resulting
 * events as either a single `chat.completion` object or an SSE stream of
 * `chat.completion.chunk` frames.
 */
import { randomUUID } from "node:crypto";
import type { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";
import { z } from "zod";
import { reasoningFromEffort } from "../common/reasoning.js";
import { normaliseStopSequences } from "../common/stop.js";
import type { Config } from "../../config.js";
import { completionDeps, type AppContext } from "../../context.js";
import { ApiError, toApiError, toOpenAiError } from "../../errors.js";
import { createDisconnectSignal } from "../../http/disconnect.js";
import { SseWriter } from "../../http/sse.js";
import {
  createMediaBudget,
  formatOmissionNote,
  resolveAttachments,
  type MediaBudget,
  type MediaSource,
  type OmittedAttachment,
} from "../../media/resolve.js";
import {
  EMPTY_USAGE,
  type Attachment,
  type FinishReason,
  type InternalMessage,
  type InternalRequest,
  type ResponseFormat,
  type ToolCall,
  type ToolDefinition,
  type Usage,
} from "../../types/internal.js";
import type { CollectedCompletion } from "../../upstream/completion.js";
import type { ResolvedModel } from "../../upstream/models.js";

// --------------------------------------------------------------- validation ---

const toolCallSchema = z.object({
  id: z.string().optional(),
  type: z.string().optional(),
  function: z.object({
    name: z.string().min(1),
    arguments: z.string().optional(),
  }),
});

const textPartSchema = z.object({ type: z.literal("text"), text: z.string() });

const imagePartSchema = z.object({
  type: z.literal("image_url"),
  image_url: z.object({ url: z.string().min(1), detail: z.string().optional() }),
});

const audioPartSchema = z.object({
  type: z.literal("input_audio"),
  input_audio: z.object({ data: z.string().min(1), format: z.string().optional() }),
});

const videoPartSchema = z.object({
  type: z.literal("video_url"),
  video_url: z.object({ url: z.string().min(1) }),
});

const filePartSchema = z.object({
  type: z.literal("file"),
  file: z.object({
    filename: z.string().optional(),
    file_data: z.string().optional(),
    file_id: z.string().optional(),
    url: z.string().optional(),
    mime_type: z.string().optional(),
  }),
});

const documentPartSchema = z.object({
  type: z.literal("document"),
  document: z.record(z.string(), z.unknown()),
});

const contentPartSchema = z.union([
  textPartSchema,
  imagePartSchema,
  audioPartSchema,
  videoPartSchema,
  filePartSchema,
  documentPartSchema,
]);

const messageSchema = z.object({
  role: z.enum(["system", "developer", "user", "assistant", "tool"]),
  content: z.union([z.string(), z.array(contentPartSchema)]).nullish(),
  tool_calls: z.array(toolCallSchema).optional(),
  tool_call_id: z.string().optional(),
  name: z.string().optional(),
});

const toolSchema = z.object({
  type: z.string().optional(),
  function: z.object({
    name: z.string().min(1),
    description: z.string().optional(),
    parameters: z.unknown().optional(),
    // Declared, not stripped: `strict: true` promises server-enforced schema
    // conformance the gateway cannot provide (the schema only reaches the prompt),
    // so it is rejected instead of disappearing without a trace — the same policy
    // `response_format.json_schema.strict` already follows.
    strict: z.boolean().optional(),
  }),
});

const toolChoiceSchema = z.union([
  z.enum(["auto", "none", "required"]),
  z.object({
    type: z.string().optional(),
    function: z.object({ name: z.string().min(1) }),
  }),
]);

const responseFormatSchema = z.union([
  z.object({ type: z.literal("text") }).passthrough(),
  z.object({ type: z.literal("json_object") }).passthrough(),
  z
    .object({
      type: z.literal("json_schema"),
      json_schema: z
        .object({
          name: z.string().optional(),
          description: z.string().optional(),
          schema: z.record(z.string(), z.unknown()).optional(),
          strict: z.boolean().optional(),
        })
        .passthrough()
        .optional(),
    })
    .passthrough(),
]);

const chatRequestSchema = z.object({
  model: z.string().min(1),
  messages: z.array(messageSchema).min(1),
  stream: z.boolean().optional(),
  stream_options: z.object({ include_usage: z.boolean().optional() }).optional(),
  // Generation knobs OpenAI clients send; the OpenCode agent loop owns the
  // sampling parameters and the generation budget, so these are accepted and
  // recorded but reported through `x_opencode.unapplied` (see
  // `unappliedParameters`) instead of being applied or rejected.
  temperature: z.number().optional(),
  top_p: z.number().optional(),
  max_tokens: z.number().optional(),
  max_completion_tokens: z.number().optional(),
  // Declared for the sake of `unappliedParameters`: `UNAPPLIED_ORDER` names it
  // and `docs/API.md` documents it as reported, but without a schema entry zod
  // stripped the key before the reporting path saw it, so a caller that set the
  // budget got a 200 with no trace of it in `x_opencode.unapplied`.
  max_output_tokens: z.number().optional(),
  stop: z.union([z.string(), z.array(z.string())]).optional(),
  n: z.number().optional(),
  reasoning_effort: z.string().optional(),
  reasoning: z.object({ effort: z.string().optional() }).optional(),
  tools: z.array(toolSchema).optional(),
  tool_choice: toolChoiceSchema.optional(),
  user: z.string().optional(),
  metadata: z.unknown().optional(),
  service_tier: z.string().optional(),
  parallel_tool_calls: z.boolean().optional(),
  // Generation knobs: accepted and recorded, reported through
  // `x_opencode.unapplied` because the OpenCode agent loop owns them.
  seed: z.unknown().optional(),
  logit_bias: z.unknown().optional(),
  presence_penalty: z.unknown().optional(),
  frequency_penalty: z.unknown().optional(),
  // Accepted for schema compatibility only; every one of them is rejected with
  // `unsupported_parameter` because the gateway cannot honour it.
  logprobs: z.boolean().optional(),
  top_logprobs: z.number().optional(),
  modalities: z.array(z.string()).optional(),
  audio: z.unknown().optional(),
  prediction: z.unknown().optional(),
  store: z.boolean().optional(),
  web_search_options: z.unknown().optional(),
  functions: z.array(z.unknown()).optional(),
  function_call: z.union([z.string(), z.object({ name: z.string().min(1) }).passthrough()]).optional(),
  response_format: responseFormatSchema.optional(),
  // Declared even though they are rejected: without a schema entry zod stripped
  // the values, so a caller asking for `best_of: 3` received a 200 carrying a
  // single completion and had no way to detect the difference.
  best_of: z.number().optional(),
  suffix: z.string().optional(),
});

type ChatRequest = z.infer<typeof chatRequestSchema>;
type ChatMessage = z.infer<typeof messageSchema>;
type ChatContentPart = z.infer<typeof contentPartSchema>;
type ChatFile = z.infer<typeof filePartSchema>["file"];

/**
 * Optional top-level request fields that OpenAI SDKs commonly serialise as an
 * explicit `null` when the caller did not set them.
 *
 * OpenAI treats such a value as "unset", so they are dropped before validation
 * instead of being rejected with a 400 (see `normaliseNullFields`).
 * `messages[].content` is deliberately absent: it is already `.nullish()` and a
 * `null` content keeps its meaning (an assistant turn with only tool calls).
 */
const NULLABLE_TOP_LEVEL_FIELDS: ReadonlySet<string> = new Set([
  "stream",
  "stream_options",
  "temperature",
  "top_p",
  "max_tokens",
  "max_completion_tokens",
  "max_output_tokens",
  "stop",
  "n",
  "reasoning_effort",
  "reasoning",
  "user",
  "metadata",
  "service_tier",
  "parallel_tool_calls",
  "seed",
  "logprobs",
  "logit_bias",
  "presence_penalty",
  "frequency_penalty",
  "response_format",
  "tools",
  "tool_choice",
  "top_logprobs",
  "modalities",
  "audio",
  "prediction",
  "store",
  "web_search_options",
  "functions",
  "function_call",
  "best_of",
  "suffix",
]);

/**
 * Drop explicit `null` values for the optional top-level request fields.
 *
 * Known-but-null fields become absent; every other key (including unknown ones)
 * is passed through untouched, so nothing else about validation changes. The
 * original object is returned when there is nothing to strip.
 */
export function normaliseNullFields(body: unknown): unknown {
  if (!isRecord(body)) return body;
  let changed = false;
  const normalised: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(body)) {
    if (value === null && NULLABLE_TOP_LEVEL_FIELDS.has(key)) {
      changed = true;
      continue;
    }
    normalised[key] = value;
  }
  return changed ? normalised : body;
}

/** Validate a chat-completions body, treating `null` optionals as absent. */
function parseChatRequest(body: unknown): ChatRequest {
  const parsed = chatRequestSchema.safeParse(normaliseNullFields(body));
  if (!parsed.success) throw invalidRequestFromZod(parsed.error);
  return parsed.data;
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
export function isTextOnlyModalities(modalities: readonly string[]): boolean {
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
  // `best_of` and `suffix` change the shape of the response and cannot be
  // emulated; the legacy completions surface already rejects both, so all three
  // OpenAI surfaces answer the same way.
  if (body.best_of !== undefined) {
    rejectUnsupported("best_of", "the gateway produces exactly one completion per request");
  }
  if (body.suffix !== undefined) {
    rejectUnsupported("suffix", "the OpenCode runtime cannot insert a suffix");
  }
}

/** `image_url.detail` values the gateway can honour: it always sends full media. */
function assertImageDetail(detail: string | undefined): void {
  if (detail === undefined || detail === "auto") return;
  throw ApiError.badRequest('`image_url.detail` must be "auto": this gateway cannot downscale media.', {
    code: "unsupported_parameter",
    param: "messages",
  });
}

/**
 * Reject media content parts on a role that cannot carry them.
 *
 * OpenAI chat messages only forward attachments for `role: "user"`; a `tool`
 * message's `content` is text-only, and `system` / `developer` / `assistant`
 * turns have no attachment slot either. The Responses adapter applies the same
 * rule to non-user input messages (see `messageDraft()` in `responses.ts`).
 *
 * `param` names the request field the caller has to change: `messages` on the
 * chat surface, `input` on the Responses surface, matching the `file_id` and
 * `detail` rejections of each.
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

/** `docs/API.md` requires a non-empty `tool_call_id` on every `role: "tool"` message. */
function assertToolCallIds(messages: ChatMessage[]): void {
  const invalid = messages.some((message) => message.role === "tool" && !hasText(message.tool_call_id));
  if (invalid) {
    throw ApiError.badRequest('Every `role: "tool"` message must carry a non-empty `tool_call_id`.', {
      code: "invalid_request",
      param: "messages",
    });
  }
}

/** True when an optional string field carries a non-empty value. */
function hasText(value: string | undefined): boolean {
  return value !== undefined && value.length > 0;
}

/**
 * True when a content part carries media rather than text.
 *
 * The role rule below is what matters here; `mediaPartCount()` is the only
 * consumer and the Responses adapter applies the same rule to its own part
 * vocabulary through `assertMediaRole()`.
 */
function isMediaPart(part: ChatContentPart): boolean {
  return part.type !== "text";
}

/**
 * Count the media content parts of one message body.
 *
 * A counted loop, not `content.filter(...).length`: the filter allocates an array
 * of references over the whole part list, and a 64 MiB body can hold hundreds of
 * thousands of minimal parts. Measured 14x cheaper at 100 000 parts, with no
 * array left for the collector.
 */
function mediaPartCount(content: ChatMessage["content"]): number {
  if (content === undefined || content === null || typeof content === "string") return 0;
  let count = 0;
  for (const part of content) {
    if (isMediaPart(part)) count += 1;
  }
  return count;
}

/**
 * Reject media on a role that cannot carry it, before the model is resolved.
 *
 * P5: the only consumer of attachments upstream is the user turn, so media on a
 * `tool` / `system` / `developer` / `assistant` message used to be downloaded,
 * charged to the request's media budget and then silently dropped as an empty
 * message. The rejection is a `400 invalid_request` naming `messages`, matching
 * the existing `file_id` / `detail` rejections.
 */
function assertMediaRoles(messages: ChatMessage[]): void {
  for (const message of messages) {
    assertMediaRole(message.role, mediaPartCount(message.content));
  }
}

/**
 * True when a normalised message carries something the upstream prompt can use.
 *
 * A-03, the OpenAI twin of COR-05 on `/v1/messages`: a message whose normalised
 * form has no text, no attachment and no tool call is dropped before the turn
 * runs, so `content: ""`, `content: null` and `content: []` cannot turn into an
 * empty prompt answered 200. A `role: "tool"` message keeps its `toolCallId` as
 * content, because the transcript has to pair it with the assistant call that
 * produced it — the same reason the Anthropic surface always keeps a
 * `tool_result`.
 */
export function hasRenderableContent(message: InternalMessage): boolean {
  return (
    message.text.trim().length > 0 ||
    (message.attachments?.length ?? 0) > 0 ||
    (message.toolCalls?.length ?? 0) > 0 ||
    message.toolCallId !== undefined
  );
}

// ----------------------------------------------------------------- routes ---

export function registerOpenAiChatRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.post("/v1/chat/completions", async (request, reply) => {
    const body = parseChatRequest(request.body);
    assertToolCallIds(body.messages);
    assertHonouredParameters(body);
    // Media stays legal on `user` only; a `tool` message's `content` is
    // text-only and the other roles have no attachment slot at all.
    assertMediaRoles(body.messages);
    // Generation knobs stay accepted: they are recorded on the internal request
    // and echoed back as `x_opencode.unapplied`.
    const unapplied = unappliedParameters(body);

    if (body.n !== undefined && body.n !== 1) {
      throw ApiError.badRequest("Only `n: 1` is supported by this gateway.", {
        code: "invalid_request",
        param: "n",
      });
    }

    // Resolve before running so unknown/disabled models fail with an HTTP status
    // even when the completion runner would only report them mid-stream.
    const resolved = await ctx.models.resolve(body.model);

    const abort = createDisconnectSignal(request, reply);
    try {
      const internal = await buildRequest(body, request, resolved, ctx.config, abort.signal);

      if (body.stream !== true) {
        const collected = await ctx.completion.collect(internal, completionDeps(ctx), {
          signal: abort.signal,
        });
        if (collected.finishReason === "error") throw failedTurnError();
        // `stop` is enforced here, exactly like the streamed path below: only the
        // visible answer is cut, the upstream turn keeps running (same trade-off
        // as the Anthropic surface's `stop_sequences`).
        const text = truncateAtStopSequences(collected.text, internal.stop);
        return reply.send(chatCompletionBody({ ...collected, text }, ctx.config.reasoningField, unapplied));
      }

      await streamChat(ctx, internal, reply, {
        includeUsage: body.stream_options?.include_usage === true,
        signal: abort.signal,
        unapplied,
      });
      return reply;
    } finally {
      abort.dispose();
    }
  });
}

// ------------------------------------------------------- request translation ---

async function buildRequest(
  body: ChatRequest,
  request: FastifyRequest,
  resolved: ResolvedModel,
  config: Config,
  signal: AbortSignal,
): Promise<InternalRequest> {
  // One budget for the whole request, so the attachment caps bound the work of
  // every message together rather than each message separately.
  const budget = createMediaBudget({ maxCount: config.maxAttachments, maxBytes: config.maxAttachmentBytes });
  // Two-phase mapping: every message is built (and validated) first, then one
  // `resolveAttachments` call downloads all of their media through a single
  // worker pool. Resolving message by message serialised the pools, so N
  // messages cost the sum of their download times instead of the maximum.
  const drafts = body.messages.map(toInternalMessageDraft);
  const messages = (await resolveMessageMedia(drafts, config, { signal, budget, field: "messages" })).filter(
    hasRenderableContent,
  );

  // A-03, mirroring COR-05 on `/v1/messages`: a message whose normalised form
  // carries no text, no attachment and no tool call is dropped (an empty
  // `content` used to become an empty internal turn), and a request whose
  // messages all drop that way is a `400 invalid_request` naming `messages`
  // instead of a billed turn run on the literal `"Continue."` fallback.
  if (messages.length === 0) {
    throw ApiError.badRequest("At least one message must carry text, media or a tool call.", {
      code: "invalid_request",
      param: "messages",
    });
  }

  const internal: InternalRequest = {
    surface: "openai.chat",
    model: resolved.canonical,
    messages,
    stream: body.stream === true,
    tools: (body.tools ?? []).map(toToolDefinition),
  };

  if (resolved.variant !== undefined) internal.variant = resolved.variant;

  const choice = toToolChoice(body.tool_choice);
  if (choice !== undefined) internal.toolChoice = choice;

  const reasoning =
    reasoningFromEffort(body.reasoning_effort) ?? reasoningFromEffort(body.reasoning?.effort, "reasoning.effort");
  if (reasoning !== undefined) internal.reasoning = reasoning;

  const responseFormat = toResponseFormat(body.response_format);
  if (responseFormat !== undefined) internal.responseFormat = responseFormat;

  // Accepted and recorded, but not forwarded: the OpenCode agent loop owns the
  // sampling parameters and the generation budget. `x_opencode.unapplied` tells
  // the caller which of them the turn could not apply.
  if (typeof body.temperature === "number") internal.temperature = body.temperature;
  if (typeof body.top_p === "number") internal.topP = body.top_p;
  if (typeof body.service_tier === "string") internal.serviceTier = body.service_tier;

  const maxTokens = body.max_completion_tokens ?? body.max_tokens;
  if (typeof maxTokens === "number") internal.maxTokens = maxTokens;

  // A-01: the shared helper enforces the documented caps (`MAX_STOP_SEQUENCES`,
  // `MAX_STOP_SEQUENCE_LENGTH`, `MAX_STOP_SEQUENCE_BYTES`) with a `400
  // invalid_request` naming `stop`, so an unbounded delimiter list can no longer
  // make the streamed filter quadratic per delta. Empty entries keep their
  // historical meaning and are dropped rather than rejected.
  const stop = normaliseStopSequences(body.stop, "stop");
  if (stop.length > 0) internal.stop = stop;

  if (body.parallel_tool_calls !== undefined) internal.parallelToolCalls = body.parallel_tool_calls;

  const conversationKey = headerValue(request, "x-conversation-id");
  if (conversationKey !== undefined) internal.conversationKey = conversationKey;

  const agent = headerValue(request, "x-opencode-agent");
  if (agent !== undefined) internal.agent = agent;

  if (isRecord(body.metadata)) internal.metadata = body.metadata;

  return internal;
}

/** One message whose media has been separated from its text, before resolution. */
export interface MessageMediaDraft {
  message: InternalMessage;
  sources: MediaSource[];
}

/**
 * Build a message without resolving its media.
 *
 * Validation of the media parts happens here (and in `assertMediaRoles()`, which
 * the route runs before the model is resolved), so an invalid part is reported
 * before any download starts.
 */
function toInternalMessageDraft(message: ChatMessage): MessageMediaDraft {
  const texts: string[] = [];
  const sources: MediaSource[] = [];

  if (typeof message.content === "string") {
    texts.push(message.content);
  } else if (Array.isArray(message.content)) {
    for (const part of message.content) {
      if (part.type === "text") {
        texts.push(part.text);
        continue;
      }
      if (part.type === "image_url") assertImageDetail(part.image_url.detail);
      const source = mediaSourceOf(part);
      if (source !== undefined) sources.push(source);
    }
  }

  const internal: InternalMessage = {
    role: message.role,
    text: texts.filter((text) => text.length > 0).join("\n"),
  };

  if (message.role === "assistant") {
    const calls = toToolCalls(message.tool_calls);
    if (calls.length > 0) internal.toolCalls = calls;
  }

  if (message.role === "tool") {
    if (message.tool_call_id !== undefined) internal.toolCallId = message.tool_call_id;
    if (message.name !== undefined) internal.name = message.name;
  }

  return { message: internal, sources };
}

/**
 * Resolve the media of every message in one `resolveAttachments` call.
 *
 * The flat result is mapped back onto the messages it came from: attachment
 * order is the declaration order (the resolver preserves it), and an omission
 * carries its declaration index, which is remapped to the message-local index so
 * each message keeps the prompt note it had when it was resolved on its own.
 */
export async function resolveMessageMedia(
  drafts: readonly MessageMediaDraft[],
  config: Config,
  options: { signal: AbortSignal; budget: MediaBudget; field: string },
): Promise<InternalMessage[]> {
  const limits = { maxCount: config.maxAttachments, maxBytes: config.maxAttachmentBytes };
  const owners: number[] = [];
  const allSources: MediaSource[] = [];
  const starts: number[] = [];
  for (const [index, draft] of drafts.entries()) {
    starts.push(allSources.length);
    // Appended one by one: `push(...array)` throws `RangeError` once the array
    // grows past the engine's argument limit (~125 000 elements), which a body
    // far below `bodyLimitBytes` can reach with minimal `image_url` parts.
    for (const source of draft.sources) {
      owners.push(index);
      allSources.push(source);
    }
  }

  const resolved =
    allSources.length > 0
      ? await resolveAttachments(allSources, config, {
          signal: options.signal,
          budget: options.budget,
          field: options.field,
        })
      : { attachments: [] as Attachment[], omitted: [] as OmittedAttachment[] };

  const omittedIndexes = new Set(resolved.omitted.map((entry) => entry.index));
  const attachmentsByMessage: Attachment[][] = drafts.map(() => []);
  let attachmentIndex = 0;
  for (let index = 0; index < allSources.length; index += 1) {
    if (omittedIndexes.has(index)) continue;
    const attachment = resolved.attachments[attachmentIndex];
    attachmentIndex += 1;
    if (attachment === undefined) break;
    const owner = owners[index];
    if (owner !== undefined) attachmentsByMessage[owner]?.push(attachment);
  }

  const omittedByMessage = new Map<number, OmittedAttachment[]>();
  for (const omission of resolved.omitted) {
    const owner = owners[omission.index];
    if (owner === undefined) continue;
    const local = omission.index - (starts[owner] ?? 0);
    const list = omittedByMessage.get(owner) ?? [];
    list.push({ ...omission, index: local });
    omittedByMessage.set(owner, list);
  }

  return drafts.map((draft, index) => {
    const message = draft.message;
    const note = formatOmissionNote(omittedByMessage.get(index) ?? [], limits);
    const text = [message.text, note].filter((part) => part.length > 0).join("\n");
    if (text.length > 0) message.text = text;
    const attachments = attachmentsByMessage[index] ?? [];
    if (attachments.length > 0) message.attachments = attachments;
    return message;
  });
}

/** The media source a non-text content part carries, if any. */
function mediaSourceOf(part: Exclude<ChatContentPart, z.infer<typeof textPartSchema>>): MediaSource | undefined {
  switch (part.type) {
    case "image_url":
      return mediaUrlSource(part.image_url.url);
    case "video_url":
      return mediaUrlSource(part.video_url.url);
    case "input_audio":
      return { base64: part.input_audio.data, mime: audioMime(part.input_audio.format) };
    case "file":
      return fileSource(part.file);
    case "document":
      return documentSource(part.document);
    default:
      return undefined;
  }
}

function toToolCalls(calls: ChatMessage["tool_calls"]): ToolCall[] {
  if (!calls) return [];
  return calls.map((call) => ({
    id: call.id && call.id.length > 0 ? call.id : `call_${randomUUID().replace(/-/g, "").slice(0, 24)}`,
    name: call.function.name,
    arguments: call.function.arguments && call.function.arguments.length > 0 ? call.function.arguments : "{}",
  }));
}

/**
 * Map OpenAI `response_format` onto the internal JSON output request.
 *
 * `json_schema.strict: true` promises server-enforced conformance the gateway
 * cannot provide — the schema is rendered into the prompt like any other
 * (see `docs/ARCHITECTURE.md` §6) — so it is rejected instead of silently
 * dropped, exactly like `logprobs`.
 */
function toResponseFormat(format: ChatRequest["response_format"]): ResponseFormat | undefined {
  if (format === undefined || format.type === "text") return undefined;
  if (format.type === "json_object") return { type: "json_object" };
  const spec = format.json_schema;
  if (spec?.strict === true) {
    rejectUnsupported("response_format.json_schema.strict", "the gateway cannot enforce a JSON schema");
  }
  return {
    type: "json_schema",
    ...(spec?.name !== undefined ? { name: spec.name } : {}),
    ...(spec?.schema !== undefined ? { schema: spec.schema } : {}),
  };
}

function toToolDefinition(tool: z.infer<typeof toolSchema>): ToolDefinition {
  if (tool.function.strict === true) {
    rejectUnsupported("tools.function.strict", "the gateway cannot enforce a tool schema");
  }
  const parameters = isRecord(tool.function.parameters) ? tool.function.parameters : { type: "object", properties: {} };
  const definition: ToolDefinition = { name: tool.function.name, parameters };
  if (tool.function.description !== undefined) definition.description = tool.function.description;
  return definition;
}

function toToolChoice(choice: ChatRequest["tool_choice"]): InternalRequest["toolChoice"] {
  if (choice === undefined) return undefined;
  if (typeof choice === "string") return choice;
  return { name: choice.function.name };
}

/** Convert a `file` content part into a resolvable media source. */
function fileSource(file: ChatFile): MediaSource {
  const name = file.filename;
  const data = file.file_data;
  if (data !== undefined && data.length > 0) {
    if (/^data:/i.test(data)) return withName({ dataUri: data }, name);
    return withName(file.mime_type !== undefined ? { base64: data, mime: file.mime_type } : { base64: data }, name);
  }
  if (file.url !== undefined && file.url.length > 0) return withName(mediaUrlSource(file.url), name);
  if (file.file_id !== undefined && file.file_id.length > 0) {
    throw ApiError.badRequest(
      "`file_id` references are not supported: send `file_data` as a base64 payload or a data URI.",
      { code: "unsupported_file_reference", param: "messages" },
    );
  }
  throw ApiError.badRequest("A `file` content part must include `file_data` or `url`.", {
    code: "invalid_request",
    param: "messages",
  });
}

/** Convert a `document` content part (plain or Anthropic-style `source`) into a media source. */
function documentSource(document: Record<string, unknown>): MediaSource {
  const nested = document["source"];
  const source = isRecord(nested) ? nested : document;

  const mime = stringField(source, "mime_type") ?? stringField(source, "mime") ?? stringField(source, "media_type");
  const name = stringField(source, "filename") ?? stringField(source, "name");
  const data = stringField(source, "data") ?? stringField(source, "base64") ?? stringField(source, "file_data");
  const url = stringField(source, "url");
  const path = stringField(source, "path");
  const fileId = stringField(source, "file_id");
  const mimePatch = mime !== undefined ? { mime } : {};

  if (data !== undefined) {
    return /^data:/i.test(data)
      ? withName({ dataUri: data }, name)
      : withName({ base64: data, ...mimePatch }, name);
  }
  if (url !== undefined) return withName(mediaUrlSource(url, mimePatch), name);
  if (path !== undefined) return withName({ path, ...mimePatch }, name);
  if (fileId !== undefined) {
    throw ApiError.badRequest(
      "`file_id` references are not supported: send the document as base64 `data`, a data URI, or `url`.",
      { code: "unsupported_file_reference", param: "messages" },
    );
  }
  throw ApiError.badRequest("A `document` content part must include `url`, base64 `data`, or `path`.", {
    code: "invalid_request",
    param: "messages",
  });
}

function withName(source: MediaSource, name: string | undefined): MediaSource {
  return name !== undefined ? { ...source, name } : source;
}

/** `url` fields may carry a data URI, which must not be sent through the URL path. */
function mediaUrlSource(url: string, extra: Partial<MediaSource> = {}): MediaSource {
  // A URI scheme is case-insensitive (RFC 3986 §3.1), so `DATA:` is the same
  // scheme as `data:`: a lowercase-only test sent a valid inline payload down the
  // remote-URL path, which answered "Unsupported attachment URL protocol: data:".
  return /^data:/i.test(url) ? { dataUri: url, ...extra } : { url, ...extra };
}

/**
 * OpenAI audio formats are short names (`wav`, `mp3`) or full MIME types.
 *
 * Exported so `/v1/responses` uses the same normalisation as
 * `/v1/chat/completions`: the two surfaces accept the same enum, so
 * `format: "mp3"` used to become `audio/mpeg` on one and `audio/mp3` on the
 * other, and the wrong value reached the upstream attachment.
 */
export function audioMime(format: string | undefined): string {
  if (format === undefined || format.trim() === "") return "audio/wav";
  const token = format.trim().toLowerCase();
  if (token.includes("/")) return token;
  const aliases: Record<string, string> = {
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
  };
  return aliases[token] ?? `audio/${token}`;
}

// --------------------------------------------------------- non-streaming out ---

function chatCompletionBody(
  collected: CollectedCompletion,
  field: ReasoningField,
  unapplied: readonly string[] = [],
): Record<string, unknown> {
  return {
    id: `chatcmpl-${randomUUID().replace(/-/g, "")}`,
    object: "chat.completion",
    created: unixSeconds(),
    model: collected.model,
    choices: [
      {
        index: 0,
        message: messagePayload(collected, field),
        finish_reason: mapFinishReason(collected.finishReason),
      },
    ],
    usage: openAiUsage(collected.usage),
    x_opencode: openCodeExtension(collected, unapplied),
  };
}

function messagePayload(collected: CollectedCompletion, field: ReasoningField): Record<string, unknown> {
  const calls = collected.calls.map((call) => ({
    id: call.id,
    type: "function",
    function: { name: call.name, arguments: call.arguments },
  }));

  // OpenAI semantics: `content` is null when the model only produced tool calls.
  const content = collected.text.length > 0 ? collected.text : calls.length > 0 ? null : "";
  const message: Record<string, unknown> = { role: "assistant", content, refusal: null };
  if (calls.length > 0) message["tool_calls"] = calls;

  if (collected.reasoningEnabled && collected.reasoning.length > 0) {
    message["reasoning_content"] = collected.reasoning;
    if (field === "both") message["reasoning"] = collected.reasoning;
  }
  return message;
}

/**
 * Native OpenCode activity, exposed as a non-standard extension object.
 * Shared with the legacy completions surface (`completions.ts`).
 *
 * `unapplied` lists the generation knobs the caller supplied that the gateway
 * could not apply, in a stable order; the key is omitted when there are none, so
 * a request that sends no such field keeps exactly its previous payload shape.
 * `cost` (P-22) is the spend the orchestrator accumulated for the turn and is
 * omitted the same way when no step reported one.
 */
export function openCodeExtension(
  collected: CollectedCompletion,
  unapplied: readonly string[] = [],
): Record<string, unknown> {
  const cost = completionCost(collected);
  return {
    session_id: collected.sessionId,
    agent: collected.agent,
    variant: collected.variant ?? null,
    reused_session: collected.reusedSession,
    // The buffered twin of the streamed terminal chunk: a cancelled turn is
    // reported as `finish_reason: "stop"`, so without this flag a caller cannot
    // tell a truncated answer from a completed one. `/v1/responses` and
    // `/v1/messages` both carry it (`docs/API.md` documents it for every
    // surface); chat and the legacy completions surface share this builder.
    interrupted: collected.finishReason === "cancelled",
    reasoning: { enabled: collected.reasoningEnabled, note: collected.note ?? null },
    native_tool_calls: collected.nativeTools,
    ...(cost === undefined ? {} : { cost }),
    ...(unapplied.length > 0 ? { unapplied: [...unapplied] } : {}),
  };
}

/**
 * The per-turn spend the orchestrator reported, when there is one.
 *
 * `session.step.ended.cost` is optional upstream and the orchestrator omits the
 * field when no step reported a positive cost (P-22), so the value is
 * normalised here: an absent or zero cost must add nothing to a payload.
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
): Record<string, unknown> | undefined {
  if (unapplied.length === 0 && cost === undefined) return undefined;
  return {
    ...(cost === undefined ? {} : { cost }),
    ...(unapplied.length > 0 ? { unapplied: [...unapplied] } : {}),
  };
}

/**
 * Map the internal usage onto OpenAI's shape.
 *
 * OpenAI counts thinking tokens inside `completion_tokens` (they are the
 * `reasoning_tokens` subset), so `completion = output + reasoning` and
 * `total = prompt + completion` always holds; `usage.totalTokens` is ignored
 * because it is the same sum and cannot disagree.
 *
 * `prompt_tokens` is the **whole** prompt the provider charged for: the
 * upstream reports `input` as the non-cached bucket only and carries the cache
 * hits in `cache.read` / `cache.write`, so summing all three is the only way
 * `prompt_tokens_details.cached_tokens` can stay a subset of `prompt_tokens`
 * (it used to exceed it) and `total_tokens` can count the cached prompt at all.
 * `/v1/messages` is deliberately different: Anthropic's `input_tokens` excludes
 * the cache buckets.
 *
 * Shared with the legacy completions surface (`completions.ts`).
 */
export function openAiUsage(usage: Usage): Record<string, unknown> {
  const prompt = usage.inputTokens + usage.cacheReadTokens + usage.cacheWriteTokens;
  const completion = usage.outputTokens + usage.reasoningTokens;
  return {
    prompt_tokens: prompt,
    completion_tokens: completion,
    total_tokens: prompt + completion,
    completion_tokens_details: { reasoning_tokens: usage.reasoningTokens },
    prompt_tokens_details: { cached_tokens: usage.cacheReadTokens },
  };
}

// ------------------------------------------------------------- streaming out ---

interface StreamOptions {
  includeUsage: boolean;
  signal: AbortSignal;
  /**
   * Generation knobs the caller supplied that the gateway could not apply; the
   * terminal chunk reports them through `x_opencode.unapplied` (P-16).
   */
  unapplied: readonly string[];
}

/**
 * Streaming `stop` enforcement for the OpenAI surfaces.
 *
 * OpenAI's `stop` truncates the visible answer at the first delimiter. The
 * gateway cannot pass the delimiter to the OpenCode agent, so the filter holds
 * back the longest delimiter minus one character between deltas (a match may
 * span a delta boundary) and stops forwarding text after a match. Only assistant
 * text is filtered — never reasoning or tool arguments — and the upstream turn
 * keeps running, exactly like the Anthropic surface's `stop_sequences`.
 */
export class StopSequenceFilter {
  readonly #sequences: readonly string[];
  readonly #hold: number;
  #pending = "";
  #matched = false;

  constructor(sequences: readonly string[]) {
    // Empty entries are dropped for parity with the buffered
    // `truncateAtStopSequences`: an empty string matches at offset 0, so keeping
    // one would truncate every answer to nothing on the streamed path only.
    this.#sequences = sequences.filter((entry) => entry.length > 0);
    this.#hold = Math.max(0, this.#sequences.reduce((longest, entry) => Math.max(longest, entry.length), 0) - 1);
  }

  /** True once a delimiter has been seen; later text is dropped. */
  get matched(): boolean {
    return this.#matched;
  }

  /** Feed a text delta; returns the part of it that may still be forwarded. */
  push(delta: string): string {
    if (this.#matched) return "";
    this.#pending += delta;
    const at = this.#firstMatch();
    if (at !== -1) {
      const emitted = this.#pending.slice(0, at);
      this.#pending = "";
      this.#matched = true;
      return emitted;
    }
    if (this.#pending.length <= this.#hold) return "";
    const emitted = this.#pending.slice(0, this.#pending.length - this.#hold);
    this.#pending = this.#pending.slice(this.#pending.length - this.#hold);
    return emitted;
  }

  /** Flush the held-back tail once the turn ends without a match. */
  finish(): string {
    if (this.#matched) return "";
    const text = this.#pending;
    this.#pending = "";
    return text;
  }

  #firstMatch(): number {
    let first = -1;
    for (const sequence of this.#sequences) {
      const at = this.#pending.indexOf(sequence);
      if (at !== -1 && (first === -1 || at < first)) first = at;
    }
    return first;
  }
}

/**
 * Truncate a complete answer at the first `stop` delimiter.
 *
 * The buffered twin of `StopSequenceFilter`, so both paths return the same
 * visible text.
 */
export function truncateAtStopSequences(text: string, sequences: readonly string[] | undefined): string {
  if (sequences === undefined || sequences.length === 0) return text;
  let first = -1;
  for (const sequence of sequences) {
    if (sequence.length === 0) continue;
    const at = text.indexOf(sequence);
    if (at !== -1 && (first === -1 || at < first)) first = at;
  }
  return first === -1 ? text : text.slice(0, first);
}

async function streamChat(
  ctx: AppContext,
  request: InternalRequest,
  reply: FastifyReply,
  options: StreamOptions,
): Promise<void> {
  const id = `chatcmpl-${randomUUID().replace(/-/g, "")}`;
  const created = unixSeconds();
  const base = { id, object: "chat.completion.chunk", created, model: request.model };
  /**
   * Chunk body for every frame before the terminal one.
   *
   * With `stream_options.include_usage` the OpenAI contract is that every other
   * chunk still carries `usage: null`, so a client can parse the field
   * unconditionally; without the option the key stays absent, exactly as before.
   */
  const chunk = options.includeUsage ? { ...base, usage: null } : base;
  const stopFilter = new StopSequenceFilter(request.stop ?? []);

  const writer = new SseWriter(reply, {
    heartbeatMs: ctx.config.sseHeartbeatMs,
    drainTimeoutMs: ctx.config.sseDrainTimeoutMs,
  });
  let started = false;
  let finishReason: FinishReason = "stop";
  let failure: ApiError | undefined;
  let usage: Usage = { ...EMPTY_USAGE };
  // Per-turn spend, reported by the orchestrator on the terminal event (P-22).
  let cost: number | undefined;
  let toolIndex = 0;
  // Length of the visible text that was produced so far, deltas and consolidated
  // end events together. It is the streamed twin of `CollectedCompletion.text`
  // and gates the documented "adopt only when longer" rule below.
  let textLength = 0;
  let reasoningLength = 0;

  // Headers are sent lazily so that a failure before the first event is still
  // reported with a proper HTTP status instead of a 200 SSE body. The writer
  // object itself exists from the start so its `closedSignal` can end the
  // upstream turn when the reader stops draining.
  const ensure = (): SseWriter => {
    if (!started) {
      started = true;
      writer.open();
      writer.send({
        ...chunk,
        choices: [{ index: 0, delta: { role: "assistant", content: "" }, finish_reason: null }],
      });
    }
    return writer;
  };

  const runSignal = AbortSignal.any(
    options.signal === undefined ? [writer.closedSignal] : [options.signal, writer.closedSignal],
  );

  ctx.metrics.activeStreams.inc({ surface: "openai.chat" });
  try {
    for await (const event of ctx.completion.run(request, completionDeps(ctx), { signal: runSignal })) {
      switch (event.kind) {
        case "start":
          ensure();
          break;

        case "text_delta": {
          const text = stopFilter.push(event.text);
          textLength += event.text.length;
          if (text.length === 0) break;
          ensure().send({
            ...chunk,
            choices: [{ index: 0, delta: { content: text }, finish_reason: null }],
          });
          break;
        }

        case "text_end": {
          // A provider may deliver the consolidated text instead of (or in
          // addition to) deltas; the buffered route and `/v1/responses` adopt it
          // only when it is longer than what the deltas produced, and the
          // streamed surfaces apply the same rule independently
          // (`docs/ARCHITECTURE.md` §4.3). Only the suffix that the stream has
          // not seen yet is emitted, so a step-level snapshot can neither
          // truncate the answer nor duplicate it.
          if (event.text.length <= textLength) break;
          const delta = event.text.slice(textLength);
          textLength = event.text.length;
          const text = stopFilter.push(delta);
          if (text.length === 0) break;
          ensure().send({
            ...chunk,
            choices: [{ index: 0, delta: { content: text }, finish_reason: null }],
          });
          break;
        }

        case "reasoning_delta": {
          reasoningLength += event.text.length;
          const delta: Record<string, string> = { reasoning_content: event.text };
          if (ctx.config.reasoningField === "both") delta["reasoning"] = event.text;
          ensure().send({ ...chunk, choices: [{ index: 0, delta, finish_reason: null }] });
          break;
        }

        case "reasoning_end": {
          // A provider may deliver the consolidated thinking summary instead of
          // (or in addition to) deltas; the buffered route and the other two
          // streamed surfaces adopt it only when it is longer than what the
          // deltas produced (`docs/ARCHITECTURE.md` §4.3). Only the suffix the
          // stream has not seen yet is emitted. Without this case a turn whose
          // thinking arrives only through `session.reasoning.ended` streamed an
          // empty `reasoning_content` while the buffered body carried it.
          if (event.text.length <= reasoningLength) break;
          const summary = event.text.slice(reasoningLength);
          reasoningLength = event.text.length;
          const delta: Record<string, string> = { reasoning_content: summary };
          if (ctx.config.reasoningField === "both") delta["reasoning"] = summary;
          ensure().send({ ...chunk, choices: [{ index: 0, delta, finish_reason: null }] });
          break;
        }

        case "tool_calls": {
          if (event.calls.length === 0) break;
          const active = ensure();
          for (const call of event.calls) {
            active.send({
              ...chunk,
              choices: [{ index: 0, delta: { tool_calls: [streamToolCall(call, toolIndex)] }, finish_reason: null }],
            });
            toolIndex += 1;
          }
          break;
        }

        case "native_tool":
          // Native tool activity is never an OpenAI `tool_call`; it is exposed
          // as a named extension event and (non-streaming) in `x_opencode`.
          if (ctx.config.exposeNativeTools) {
            ensure().send({ type: "opencode.tool_call", activity: event.activity }, ctx.config.nativeToolEventName);
          }
          break;

        case "usage":
          usage = event.usage;
          break;

        case "end":
          finishReason = event.finishReason;
          if (event.finishReason === "error") failure = failedTurnError();
          usage = event.usage;
          cost = completionCost(event);
          break;

        case "error":
          if (!started) throw event.error;
          writer.send(openAiErrorFrame(event.error));
          return;

        default:
          break;
      }
      // Throttle the producer when the client is not reading: `send()` never
      // blocks, so without this wait a slow reader would grow the write queue
      // without bound (bounded by the writer's drain timeout).
      await writer.drain();
    }

    // A turn the upstream ended with `error` is a failure, not a completion:
    // route it through the same paths as `kind: "error"` so the caller gets a
    // real HTTP status when nothing was sent yet, an in-band error frame once
    // the head is committed, and never a finish chunk or `[DONE]`.
    if (failure !== undefined) throw failure;

    // Release the text the stop-delimiter lookahead held back, then finish.
    const tail = stopFilter.finish();
    if (tail.length > 0) {
      ensure().send({
        ...chunk,
        choices: [{ index: 0, delta: { content: tail }, finish_reason: null }],
      });
    }

    const active = ensure();
    const extension = streamOpenCodeExtension(options.unapplied, cost);
    active.send({
      ...chunk,
      choices: [{ index: 0, delta: {}, finish_reason: mapFinishReason(finishReason) }],
      // P-16/P-22: the terminal chunk names the ignored generation knobs and the
      // per-turn cost, exactly like the buffered body; a turn that has neither
      // keeps its previous frame shape.
      ...(extension === undefined ? {} : { x_opencode: extension }),
    });
    if (options.includeUsage) {
      active.send({ ...base, choices: [], usage: openAiUsage(usage) });
    }
    active.send("[DONE]");
  } catch (error) {
    const apiError = toApiError(error, "The chat completion stream failed.");
    if (!started) throw apiError;
    writer.send(openAiErrorFrame(apiError));
  } finally {
    // Only a writer whose head was written may end the response: calling
    // `close()` on a stream that never opened would send an implicit 200 and
    // hide the real HTTP status of a pre-stream failure.
    if (started) writer.close();
    ctx.metrics.activeStreams.dec({ surface: "openai.chat" });
  }
}

function streamToolCall(call: ToolCall, index: number): Record<string, unknown> {
  return {
    index,
    id: call.id,
    type: "function",
    function: { name: call.name, arguments: call.arguments },
  };
}

// ------------------------------------------------------------------ helpers ---

/** Map the internal finish reason onto the OpenAI wire value; shared with `completions.ts`. */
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

/**
 * Where thinking output is reported, taken from `Config.reasoningField`
 * (`OPENCODE_REASONING_FIELD`): `reasoning_content` (the DeepSeek-compatible
 * default) or `both` (adds a `reasoning` alias). Read from the server config on
 * every request so two gateways in one process cannot share the setting.
 */
type ReasoningField = Config["reasoningField"];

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

function invalidRequestFromZod(error: z.ZodError): ApiError {
  const issue = error.issues[0];
  if (issue === undefined) return ApiError.badRequest("Invalid request body.", { code: "invalid_request" });
  const path = issue.path.map((segment) => String(segment)).join(".");
  return ApiError.badRequest(path === "" ? issue.message : `${issue.message} (at ${path})`, {
    code: "invalid_request",
    param: path === "" ? undefined : path,
  });
}

/** Read a non-empty, trimmed request header. Shared with the legacy surface. */
export function headerValue(request: FastifyRequest, name: string): string | undefined {
  const raw = request.headers[name];
  if (typeof raw === "string") {
    const trimmed = raw.trim();
    return trimmed === "" ? undefined : trimmed;
  }
  if (Array.isArray(raw)) {
    const first = raw[0];
    return typeof first === "string" && first.trim() !== "" ? first.trim() : undefined;
  }
  return undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function stringField(record: Record<string, unknown>, key: string): string | undefined {
  const value = record[key];
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

function unixSeconds(): number {
  return Math.floor(Date.now() / 1000);
}
