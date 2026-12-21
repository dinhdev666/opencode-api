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
import { isRecord } from "../../util.js";
import { headerValue } from "../common/http.js";
import {
  assertImageDetailAuto,
  isDataUri,
  mediaSourceFromUrl,
  recordAttachmentOmission,
  resolveMessageMedia,
  type MessageMediaDraft,
} from "../common/media.js";
import { reasoningFromEffort } from "../common/reasoning.js";
import { stripNullFields } from "../common/request.js";
import { normaliseStopSequences, StopSequenceFilter, truncateAtStopSequences } from "../common/stop.js";
import type { Config } from "../../config.js";
import { requestKeyFingerprint } from "../../auth.js";
import { completionDeps, type AppContext } from "../../context.js";
import { ApiError, toApiError } from "../../errors.js";
import { createDisconnectSignal } from "../../http/disconnect.js";
import { SseWriter, combineStreamSignal, sseWriterOptions } from "../../http/sse.js";
import { createMediaBudget, type MediaSource } from "../../media/resolve.js";
import {
  EMPTY_USAGE,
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
import {
  assertHonouredParameters,
  assertMediaRole,
  assertSingleCompletion,
  audioMime,
  completionCost,
  failedTurnError,
  hasRenderableContent,
  invalidRequestFromZod,
  mapFinishReason,
  type OpenAiErrorMetadata,
  openAiErrorFrame,
  openAiUsage,
  openCodeExtension,
  rejectUnsupported,
  streamOpenCodeExtension,
  unappliedParameters,
  unixSeconds,
} from "./shared.js";

export {
  assertHonouredParameters,
  assertMediaRole,
  audioMime,
  completionCost,
  hasRenderableContent,
  mapFinishReason,
  openAiUsage,
  openCodeExtension,
  rejectUnsupported,
  streamOpenCodeExtension,
  unappliedParameters,
} from "./shared.js";
export { resolveMessageMedia, type MessageMediaDraft } from "../common/media.js";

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
  // Only function tools exist in the OpenAI chat vocabulary; a different
  // `type` names a tool kind the gateway cannot bridge.
  type: z.literal("function").optional(),
  function: z.object({
    name: z.string().min(1),
    description: z.string().optional(),
    // A JSON Schema object. It used to be `z.unknown()`, and `toToolDefinition()`
    // replaced any non-record value (`"oops"`, `[]`, `null`) with an empty object
    // schema, silently changing the caller's tool contract. Optional stays
    // "default to an empty object schema"; a defined non-record is rejected by
    // zod with `400 invalid_request` naming
    // `tools.<index>.function.parameters`.
    parameters: z.record(z.string(), z.unknown()).optional(),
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
 * The request fields and message drafts that are fully validated without I/O.
 *
 * I-01: tool schemas, `tool_choice`, reasoning effort, `response_format`, `stop`
 * and the message media parts are pure inputs. They are normalised and validated
 * as soon as the body parses — before the model is resolved and before any media
 * is downloaded — so an invalid request cannot spend a model lookup or an
 * outbound fetch before it is rejected. Only the media resolution itself stays
 * asynchronous.
 */
interface PreparedChatRequest {
  drafts: MessageMediaDraft[];
  tools: ToolDefinition[];
  toolChoice: InternalRequest["toolChoice"];
  reasoning: InternalRequest["reasoning"];
  responseFormat: ResponseFormat | undefined;
  stop: string[];
}

/**
 * Run every pure request check and normalisation once.
 *
 * The message drafts are built here too: `toInternalMessageDraft()` validates
 * content parts (`image_url.detail`, `file_id`, document sources) without
 * touching the network, so those errors are reported before the model lookup.
 */
function prepareChatRequest(body: ChatRequest): PreparedChatRequest {
  assertToolCallIds(body.messages);
  assertHonouredParameters(body);
  // Media stays legal on `user` only; a `tool` message's `content` is
  // text-only and the other roles have no attachment slot at all.
  assertMediaRoles(body.messages);
  assertSingleCompletion(body.n);

  const tools = (body.tools ?? []).map(toToolDefinition);
  const toolChoice = toToolChoice(body.tool_choice);
  assertToolChoiceSatisfiable(tools, toolChoice);

  const reasoning =
    reasoningFromEffort(body.reasoning_effort) ?? reasoningFromEffort(body.reasoning?.effort, "reasoning.effort");
  const responseFormat = toResponseFormat(body.response_format);
  // A-01: the shared helper enforces the documented caps (`MAX_STOP_SEQUENCES`,
  // `MAX_STOP_SEQUENCE_LENGTH`, `MAX_STOP_SEQUENCE_CHARS`) with a `400
  // invalid_request` naming `stop`, so an unbounded delimiter list can no longer
  // make the streamed filter quadratic per delta. Empty entries keep their
  // historical meaning and are dropped rather than rejected.
  const stop = normaliseStopSequences(body.stop, "stop");
  const drafts = body.messages.map(toInternalMessageDraft);

  return { drafts, tools, toolChoice, reasoning, responseFormat, stop };
}

/**
 * Optional top-level request fields that OpenAI SDKs commonly serialise as an
 * explicit `null` when the caller did not set them.
 *
 * OpenAI treats such a value as "unset", so they are dropped before validation
 * instead of being rejected with a 400 (see `stripNullFields`).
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

/** Validate a chat-completions body, treating `null` optionals as absent. */
function parseChatRequest(body: unknown): ChatRequest {
  const parsed = chatRequestSchema.safeParse(stripNullFields(body, NULLABLE_TOP_LEVEL_FIELDS));
  if (!parsed.success) throw invalidRequestFromZod(parsed.error);
  return parsed.data;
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

// ----------------------------------------------------------------- routes ---

export function registerOpenAiChatRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.post("/v1/chat/completions", async (request, reply) => {
    const body = parseChatRequest(request.body);
    // I-01: every pure check and normalisation runs before the model lookup and
    // before any media is downloaded, so an invalid request costs neither.
    const prepared = prepareChatRequest(body);
    // Generation knobs stay accepted: they are recorded on the internal request
    // and echoed back as `x_opencode.unapplied`.
    const unapplied = unappliedParameters(body);

    // Resolve before running so unknown/disabled models fail with an HTTP status
    // even when the completion runner would only report them mid-stream.
    const resolved = await ctx.models.resolve(body.model);

    const abort = createDisconnectSignal(request, reply);
    try {
      const internal = await buildRequest(body, prepared, request, resolved, ctx, abort.signal);

      if (body.stream !== true) {
        const collected = await ctx.completion.collect(internal, completionDeps(ctx), {
          signal: abort.signal,
          requestId: request.id,
          keyFingerprint: requestKeyFingerprint(request),
        });
        if (collected.finishReason === "error") throw failedTurnError();
        // `stop` is enforced here, exactly like the streamed path below: only the
        // visible answer is cut, the upstream turn keeps running (same trade-off
        // as the Anthropic surface's `stop_sequences`).
        const text = truncateAtStopSequences(collected.text, internal.stop);
        return reply.send(
          chatCompletionBody({ ...collected, text }, ctx.config.reasoningField, unapplied, internal.stop ?? []),
        );
      }

      await streamChat(ctx, internal, reply, {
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

async function buildRequest(
  body: ChatRequest,
  prepared: PreparedChatRequest,
  request: FastifyRequest,
  resolved: ResolvedModel,
  ctx: AppContext,
  signal: AbortSignal,
): Promise<InternalRequest> {
  const config = ctx.config;
  // One budget for the whole request, so the attachment caps bound the work of
  // every message together rather than each message separately.
  const budget = createMediaBudget({ maxCount: config.maxAttachments, maxBytes: config.maxAttachmentBytes });
  // Two-phase mapping: every message is built (and validated) first, then one
  // `resolveAttachments` call downloads all of their media through a single
  // worker pool. Resolving message by message serialised the pools, so N
  // messages cost the sum of their download times instead of the maximum.
  const messages = (
    await resolveMessageMedia(prepared.drafts, config, {
      signal,
      budget,
      field: "messages",
      onOmit: (omission) => recordAttachmentOmission(ctx, omission),
    })
  ).filter(hasRenderableContent);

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
    tools: prepared.tools,
  };

  if (resolved.variant !== undefined) internal.variant = resolved.variant;

  if (prepared.toolChoice !== undefined) internal.toolChoice = prepared.toolChoice;

  if (prepared.reasoning !== undefined) internal.reasoning = prepared.reasoning;

  if (prepared.responseFormat !== undefined) internal.responseFormat = prepared.responseFormat;

  // Accepted and recorded, but not forwarded: the OpenCode agent loop owns the
  // sampling parameters and the generation budget. `x_opencode.unapplied` tells
  // the caller which of them the turn could not apply.
  if (typeof body.temperature === "number") internal.temperature = body.temperature;
  if (typeof body.top_p === "number") internal.topP = body.top_p;
  if (typeof body.service_tier === "string") internal.serviceTier = body.service_tier;

  const maxTokens = body.max_completion_tokens ?? body.max_tokens;
  if (typeof maxTokens === "number") internal.maxTokens = maxTokens;

  if (prepared.stop.length > 0) internal.stop = prepared.stop;

  if (body.parallel_tool_calls !== undefined) internal.parallelToolCalls = body.parallel_tool_calls;

  const conversationKey = headerValue(request, "x-conversation-id");
  if (conversationKey !== undefined) internal.conversationKey = conversationKey;

  const agent = headerValue(request, "x-opencode-agent");
  if (agent !== undefined) internal.agent = agent;

  if (isRecord(body.metadata)) internal.metadata = body.metadata;

  return internal;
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
      if (part.type === "image_url") assertImageDetailAuto(part.image_url.detail, "image_url.detail", "messages");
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

/** The media source a non-text content part carries, if any. */
function mediaSourceOf(part: Exclude<ChatContentPart, z.infer<typeof textPartSchema>>): MediaSource | undefined {
  switch (part.type) {
    case "image_url":
      return mediaSourceFromUrl(part.image_url.url);
    case "video_url":
      return mediaSourceFromUrl(part.video_url.url);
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
  // The schema already guarantees a record when `parameters` is present; only
  // an omitted value falls back to the empty object schema (B-19).
  const parameters = tool.function.parameters ?? { type: "object", properties: {} };
  const definition: ToolDefinition = { name: tool.function.name, parameters };
  if (tool.function.description !== undefined) definition.description = tool.function.description;
  return definition;
}

function toToolChoice(choice: ChatRequest["tool_choice"]): InternalRequest["toolChoice"] {
  if (choice === undefined) return undefined;
  if (typeof choice === "string") return choice;
  return { name: choice.function.name };
}

/**
 * Reject a `tool_choice` the declared tools cannot satisfy (I-01).
 *
 * This mirrors the orchestrator's `assertToolChoiceHasTools()` in
 * `src/adapter/common/tools.ts` so the same `400 invalid_request` naming
 * `tool_choice` is reported immediately after body parsing, before the model is
 * resolved or media downloaded. The orchestrator keeps its own check for
 * requests that reach it without passing through this adapter.
 */
function assertToolChoiceSatisfiable(tools: ToolDefinition[], choice: InternalRequest["toolChoice"]): void {
  if (choice === undefined) return;
  if (tools.length === 0) {
    if (choice === "required" || typeof choice === "object") {
      throw ApiError.badRequest(
        "`tool_choice` requires a tool call, but the request declared no `tools`.",
        { code: "invalid_request", param: "tool_choice" },
      );
    }
    return;
  }
  if (typeof choice === "object" && !tools.some((tool) => tool.name === choice.name)) {
    throw ApiError.badRequest(`\`tool_choice\` names unknown tool '${choice.name}'.`, {
      code: "invalid_request",
      param: "tool_choice",
    });
  }
}

/** Convert a `file` content part into a resolvable media source. */
function fileSource(file: ChatFile): MediaSource {
  const name = file.filename;
  const data = file.file_data;
  if (data !== undefined && data.length > 0) {
    if (isDataUri(data)) return withName({ dataUri: data }, name);
    return withName(file.mime_type !== undefined ? { base64: data, mime: file.mime_type } : { base64: data }, name);
  }
  if (file.url !== undefined && file.url.length > 0) return withName(mediaSourceFromUrl(file.url), name);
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
    return isDataUri(data)
      ? withName({ dataUri: data }, name)
      : withName({ base64: data, ...mimePatch }, name);
  }
  if (url !== undefined) return withName(mediaSourceFromUrl(url, mimePatch), name);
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

// --------------------------------------------------------- non-streaming out ---

function chatCompletionBody(
  collected: CollectedCompletion,
  field: ReasoningField,
  unapplied: readonly string[] = [],
  stop: readonly string[] = [],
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
    x_opencode: openCodeExtension(collected, unapplied, stop),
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

  const writer = new SseWriter(reply, sseWriterOptions(ctx.config));
  let started = false;
  let finishReason: FinishReason = "stop";
  let failure: ApiError | undefined;
  let usage: Usage = { ...EMPTY_USAGE };
  /** True once the turn reported a usage snapshot (F-12 accounting). */
  let sawUsage = false;
  // Per-turn spend, reported by the orchestrator on the terminal event (P-22).
  let cost: number | undefined;
  let toolIndex = 0;
  // Length of the visible text that was produced so far, deltas and consolidated
  // end events together. It is the streamed twin of `CollectedCompletion.text`
  // and gates the documented "adopt only when longer" rule below.
  let textLength = 0;
  let reasoningLength = 0;
  let fallbackFrom: string | undefined;
  let fallbackAttempts: number | undefined;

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

  const runSignal = combineStreamSignal(options.signal, writer);

  /**
   * Release the text the stop-delimiter lookahead still holds.
   *
   * The filter withholds a trailing window that no later delta can complete into
   * a delimiter yet, so on a failure the held tail is the only copy of the
   * answer's last characters. Flushing it through an ordinary content chunk
   * before the terminal error frame keeps the partial answer the caller was
   * already promised through the deltas (B-11).
   */
  const flushStopTail = (): void => {
    const tail = stopFilter.finish();
    if (tail.length === 0) return;
    ensure().send({
      ...chunk,
      choices: [{ index: 0, delta: { content: tail }, finish_reason: null }],
    });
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

  ctx.metrics.activeStreams.inc({ surface: "openai.chat" });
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
          // The filter releases a prefix that no later delta can complete into a
          // delimiter; `push()` returns exactly the text not yet on the wire, so
          // a frame it merely held back is released by a later call and an empty
          // frame is never produced.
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
          if (!started) throw event.error;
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
          break;
      }
      // Throttle the producer when the client is not reading: `send()` never
      // blocks, so without this wait a slow reader would grow the write queue
      // without bound (bounded by the writer's drain timeout).
      await writer.drain();
    }

    // Release the text the stop-delimiter lookahead held back. This runs before
    // the failure exit below because the filter withholds the delta it just
    // consumed: on a turn that ends with `error` the held tail is the only copy
    // of the answer's last characters, so dropping it here truncated the partial
    // text the caller had already been promised through the deltas.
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
    // F-12: an errored turn's `end` event carries usage and cost; report them
    // on the terminal error frame through the same extension.
    writer.send(openAiErrorFrame(apiError, errorMetadata()));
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

/**
 * Where thinking output is reported, taken from `Config.reasoningField`
 * (`OPENCODE_REASONING_FIELD`): `reasoning_content` (the DeepSeek-compatible
 * default) or `both` (adds a `reasoning` alias). Read from the server config on
 * every request so two gateways in one process cannot share the setting.
 */
type ReasoningField = Config["reasoningField"];

function stringField(record: Record<string, unknown>, key: string): string | undefined {
  const value = record[key];
  return typeof value === "string" && value.length > 0 ? value : undefined;
}
