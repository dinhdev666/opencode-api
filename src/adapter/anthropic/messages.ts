/**
 * Anthropic Messages surface: `POST /v1/messages`.
 *
 * The route validates the Anthropic wire format, normalises it into an
 * `InternalRequest` (see `src/types/internal.ts`) and re-frames the normalised
 * `CompletionEvent` stream back into Anthropic JSON or Anthropic SSE.
 *
 * Extensions implemented on top of the Anthropic contract, all documented in
 * README.md:
 *   - a top-level `reasoning_effort` string accepted as an OpenAI-style
 *     convenience alias for `thinking` (see `reasoning_effort` below),
 *   - non-standard `audio` and `video` content blocks,
 *   - the `x_opencode` object attached to the response payload.
 */
import { randomBytes } from "node:crypto";
import type { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";
import { z } from "zod";

import { completionDeps, type AppContext } from "../../context.js";
import { ApiError, toAnthropicError, toApiError } from "../../errors.js";
import { createDisconnectSignal } from "../../http/disconnect.js";
import { SseWriter } from "../../http/sse.js";
import { resolveAttachment } from "../../media/resolve.js";
import type { CollectedCompletion } from "../../upstream/completion.js";
import type {
  Attachment,
  FinishReason,
  InternalMessage,
  InternalRequest,
  ToolCall,
  ToolDefinition,
  Usage,
} from "../../types/internal.js";
import { EMPTY_USAGE } from "../../types/internal.js";
import { reasoningFromEffort, reasoningFromThinking } from "../common/reasoning.js";

/** Metrics label used by this surface. */
export const ANTHROPIC_MESSAGES_SURFACE = "anthropic.messages";

// ---------------------------------------------------------------- schemas ---

const cacheControlSchema = z.unknown().optional();

const textBlockSchema = z.object({
  type: z.literal("text"),
  text: z.string(),
  cache_control: cacheControlSchema,
});

const base64SourceSchema = z.object({
  type: z.literal("base64"),
  media_type: z.string(),
  data: z.string(),
});

const urlSourceSchema = z.object({
  type: z.literal("url"),
  url: z.string(),
});

/** Anthropic document source that carries inline plain text rather than bytes. */
const textSourceSchema = z.object({
  type: z.literal("text"),
  media_type: z.string().optional(),
  data: z.string(),
});

const imageBlockSchema = z.object({
  type: z.literal("image"),
  source: z.union([base64SourceSchema, urlSourceSchema]),
  cache_control: cacheControlSchema,
});

const documentBlockSchema = z.object({
  type: z.literal("document"),
  source: z.union([base64SourceSchema, urlSourceSchema, textSourceSchema]),
  title: z.string().optional(),
  context: z.string().optional(),
  cache_control: cacheControlSchema,
});

/** Non-standard extension: audio input. */
const audioBlockSchema = z.object({
  type: z.literal("audio"),
  source: base64SourceSchema,
});

/** Non-standard extension: video input. */
const videoBlockSchema = z.object({
  type: z.literal("video"),
  source: z.union([base64SourceSchema, urlSourceSchema]),
});

const toolUseBlockSchema = z.object({
  type: z.literal("tool_use"),
  id: z.string(),
  name: z.string(),
  input: z.unknown().optional(),
  cache_control: cacheControlSchema,
});

const toolResultContentSchema = z.union([
  z.string(),
  z.array(z.union([textBlockSchema, imageBlockSchema, documentBlockSchema])),
]);

const toolResultBlockSchema = z.object({
  type: z.literal("tool_result"),
  tool_use_id: z.string(),
  content: toolResultContentSchema.optional(),
  is_error: z.boolean().optional(),
  cache_control: cacheControlSchema,
});

/**
 * Thinking blocks are accepted for multi-turn compatibility (Anthropic clients
 * replay them verbatim). The gateway has nowhere to store provider-side
 * thinking state, so their content is validated and then ignored.
 */
const thinkingBlockSchema = z.object({
  type: z.literal("thinking"),
  thinking: z.string(),
  signature: z.string().optional(),
});

const redactedThinkingBlockSchema = z.object({
  type: z.literal("redacted_thinking"),
  data: z.string(),
});

const contentBlockSchema = z.discriminatedUnion("type", [
  textBlockSchema,
  imageBlockSchema,
  documentBlockSchema,
  audioBlockSchema,
  videoBlockSchema,
  toolUseBlockSchema,
  toolResultBlockSchema,
  thinkingBlockSchema,
  redactedThinkingBlockSchema,
]);

const messageSchema = z.object({
  role: z.enum(["user", "assistant"]),
  content: z.union([z.string(), z.array(contentBlockSchema)]),
});

const systemSchema = z.union([
  z.string(),
  z.array(z.object({ type: z.literal("text"), text: z.string(), cache_control: cacheControlSchema })),
]);

const toolSchema = z.object({
  name: z.string(),
  description: z.string().optional(),
  input_schema: z.record(z.string(), z.unknown()),
  cache_control: cacheControlSchema,
});

const toolChoiceSchema = z.discriminatedUnion("type", [
  z.object({ type: z.literal("auto") }),
  z.object({ type: z.literal("any") }),
  z.object({ type: z.literal("none") }),
  z.object({ type: z.literal("tool"), name: z.string() }),
]);

const thinkingSchema = z.object({
  type: z.enum(["enabled", "disabled"]),
  budget_tokens: z.number().optional(),
});

/** Request schema of `POST /v1/messages`. */
const anthropicMessageBaseSchema = z.object({
  model: z.string().min(1),
  messages: z.array(messageSchema).min(1),
  max_tokens: z.number(),
  system: systemSchema.optional(),
  stream: z.boolean().optional(),
  temperature: z.number().optional(),
  top_p: z.number().optional(),
  /** Accepted and ignored: OpenCode has no top-k sampler control. */
  top_k: z.number().optional(),
  stop_sequences: z.array(z.string()).optional(),
  metadata: z.object({ user_id: z.string().optional() }).optional(),
  tools: z.array(toolSchema).optional(),
  tool_choice: toolChoiceSchema.optional(),
  thinking: thinkingSchema.optional(),
  /**
   * OpenAI-style convenience alias for `thinking`: `"low"`, `"high"`, `"max"`, …
   * It is mapped with `reasoningFromEffort()` and ignored when `thinking` is
   * present.
   */
  reasoning_effort: z.string().optional(),
  /** Accepted and ignored. */
  service_tier: z.string().optional(),
  /** Accepted and ignored. */
  container: z.unknown().optional(),
  /** Accepted and ignored. */
  mcp_servers: z.array(z.unknown()).optional(),
});

export const anthropicMessagesSchema = anthropicMessageBaseSchema;

/** Request schema of `POST /v1/messages/count_tokens` (`max_tokens` optional). */
export const anthropicCountTokensSchema = anthropicMessageBaseSchema.extend({
  max_tokens: z.number().optional(),
});

export type AnthropicMessagesBody = z.infer<typeof anthropicMessagesSchema>;
export type AnthropicCountTokensBody = z.infer<typeof anthropicCountTokensSchema>;
/** Superset body accepted by the shared normaliser. */
export type AnthropicRequestInput = AnthropicCountTokensBody;
type ContentBlock = z.infer<typeof contentBlockSchema>;
type MediaBlock = Extract<ContentBlock, { type: "audio" | "document" | "image" | "video" }>;
type ToolResultContent = z.infer<typeof toolResultContentSchema>;

// ------------------------------------------------------------ response ---

export type AnthropicStopReason = "end_turn" | "max_tokens" | "tool_use" | "stop_sequence" | "refusal" | null;

export interface AnthropicUsagePayload {
  input_tokens: number;
  output_tokens: number;
  cache_creation_input_tokens: number;
  cache_read_input_tokens: number;
}

export interface AnthropicThinkingBlock {
  type: "thinking";
  thinking: string;
  signature: string;
}

export interface AnthropicTextBlock {
  type: "text";
  text: string;
}

export interface AnthropicToolUseBlock {
  type: "tool_use";
  id: string;
  name: string;
  input: Record<string, unknown>;
}

export type AnthropicContentBlock = AnthropicThinkingBlock | AnthropicTextBlock | AnthropicToolUseBlock;

/** Non-standard gateway extension attached to every Anthropic response. */
export interface AnthropicOpenCodeExtension {
  session_id: string;
  agent: string;
  variant: string | null;
  reused_session: boolean;
  native_tool_calls: number;
}

export interface AnthropicMessageResponse {
  id: string;
  type: "message";
  role: "assistant";
  /** Canonical `provider/model` reference. */
  model: string;
  content: AnthropicContentBlock[];
  stop_reason: AnthropicStopReason;
  stop_sequence: string | null;
  usage: AnthropicUsagePayload;
  x_opencode: AnthropicOpenCodeExtension;
}

// ------------------------------------------------------------- parsing ---

/** Options that shape the normalisation of an Anthropic body. */
export interface ToInternalOptions {
  ctx: AppContext;
  /** Canonical `provider/model` reference to use for the internal request. */
  model: string;
  /** Explicit thinking-effort variant parsed from `model#variant`. */
  variant?: string;
  conversationKey?: string;
  agent?: string;
  signal?: AbortSignal;
  /**
   * When false, media blocks are not fetched or decoded; they contribute a
   * short placeholder instead. Used by `count_tokens`, which only needs text.
   */
  resolveMedia?: boolean;
}

function parseOrThrow<S extends z.ZodType>(schema: S, body: unknown, label: string): z.output<S> {
  const parsed = schema.safeParse(body);
  if (parsed.success) return parsed.data;
  const issue = parsed.error.issues[0];
  const path = issue ? issue.path.map((segment) => String(segment)).join(".") : "";
  const detail = issue?.message ?? "the request body is not valid JSON";
  throw ApiError.badRequest(`Invalid ${label}${path.length > 0 ? `: \`${path}\`` : ""} — ${detail}`, {
    code: "invalid_request",
    param: path.length > 0 ? path : label,
  });
}

/** Validate a `POST /v1/messages` body. */
export function parseAnthropicMessagesBody(body: unknown): AnthropicMessagesBody {
  return parseOrThrow(anthropicMessagesSchema, body, "request body");
}

/** Validate a `POST /v1/messages/count_tokens` body. */
export function parseAnthropicCountTokensBody(body: unknown): AnthropicCountTokensBody {
  return parseOrThrow(anthropicCountTokensSchema, body, "request body");
}

function systemToText(system: AnthropicRequestInput["system"]): string {
  if (system === undefined) return "";
  if (typeof system === "string") return system;
  return system
    .map((block) => block.text)
    .filter((text) => text.length > 0)
    .join("\n\n");
}

function argumentsFromInput(input: unknown): string {
  if (input === undefined || input === null) return "{}";
  try {
    return JSON.stringify(input) ?? "{}";
  } catch {
    return "{}";
  }
}

function toolResultText(content: ToolResultContent | undefined): string {
  if (content === undefined) return "";
  if (typeof content === "string") return content;
  const parts: string[] = [];
  for (const block of content) {
    if (block.type === "text") parts.push(block.text);
    else if (block.type === "image") parts.push("[image content omitted]");
    else parts.push("[document content omitted]");
  }
  return parts.join("\n");
}

function mediaPlaceholder(block: MediaBlock): string {
  const source = block.source;
  const hint = source.type === "url" ? source.url : (source.media_type ?? "");
  return `[${block.type}${hint.length > 0 ? `: ${hint}` : ""}]`;
}

/**
 * Turn one media block into an `Attachment`, or into text when the block
 * carries inline text (`document` with a `text` source) or media resolution is
 * switched off.
 */
async function resolveMediaBlock(block: MediaBlock, options: ToInternalOptions): Promise<Attachment | string> {
  if (block.type === "document" && block.source.type === "text") {
    // Anthropic's inline-text document source carries plain text, not bytes.
    return [block.title, block.context, block.source.data]
      .filter((part): part is string => typeof part === "string" && part.length > 0)
      .join("\n");
  }
  if (options.resolveMedia === false) return mediaPlaceholder(block);

  const source = block.source;
  if (source.type === "base64") {
    return await resolveAttachment({ base64: source.data, mime: source.media_type }, options.ctx.config, {
      field: "messages",
      signal: options.signal,
    });
  }
  if (source.type === "url") {
    return await resolveAttachment({ url: source.url }, options.ctx.config, {
      field: "messages",
      signal: options.signal,
    });
  }
  return mediaPlaceholder(block);
}

function mapToolChoice(choice: AnthropicRequestInput["tool_choice"]): InternalRequest["toolChoice"] {
  if (choice === undefined) return undefined;
  switch (choice.type) {
    case "auto":
      return "auto";
    case "any":
      return "required";
    case "none":
      return "none";
    case "tool":
      return { name: choice.name };
    default:
      return undefined;
  }
}

/**
 * Normalise a validated Anthropic body into the internal request model.
 *
 * Media blocks are resolved through `resolveAttachment()`; `tool_use` blocks
 * become assistant `toolCalls`; `tool_result` blocks become `role: "tool"`
 * messages; `system` text becomes a leading `system` message. Fields the
 * gateway cannot honour (`top_k`, `service_tier`, `container`, `mcp_servers`)
 * are accepted and ignored.
 */
export async function toInternalRequest(
  body: AnthropicRequestInput,
  options: ToInternalOptions,
): Promise<InternalRequest> {
  const messages: InternalMessage[] = [];
  const systemText = systemToText(body.system);
  if (systemText.length > 0) messages.push({ role: "system", text: systemText });

  const toolNames = new Map<string, string>();

  for (const message of body.messages) {
    if (typeof message.content === "string") {
      messages.push({ role: message.role, text: message.content });
      continue;
    }

    const textParts: string[] = [];
    const attachments: Attachment[] = [];
    const toolCalls: ToolCall[] = [];
    const toolResults: InternalMessage[] = [];

    // Media resolution is the only asynchronous part of a message. The blocks are
    // independent, so resolve them concurrently and re-assemble the results in
    // declaration order; the attachment caps still bound the work.
    const mediaBlocks = message.content.filter(
      (block): block is MediaBlock =>
        block.type === "image" || block.type === "document" || block.type === "audio" || block.type === "video",
    );
    const resolvedMedia = await Promise.all(mediaBlocks.map((block) => resolveMediaBlock(block, options)));
    let mediaCursor = 0;

    for (const block of message.content) {
      switch (block.type) {
        case "text": {
          textParts.push(block.text);
          break;
        }
        case "thinking":
        case "redacted_thinking": {
          // Accepted for multi-turn compatibility; not representable internally.
          break;
        }
        case "image":
        case "document":
        case "audio":
        case "video": {
          const resolved = resolvedMedia[mediaCursor];
          mediaCursor += 1;
          // Unreachable: `resolvedMedia` has one entry per media block.
          if (resolved === undefined) break;
          if (typeof resolved === "string") textParts.push(resolved);
          else attachments.push(resolved);
          break;
        }
        case "tool_use": {
          if (message.role !== "assistant") {
            throw ApiError.badRequest("`tool_use` blocks are only allowed in assistant messages.", {
              code: "invalid_request",
              param: "messages",
            });
          }
          toolCalls.push({ id: block.id, name: block.name, arguments: argumentsFromInput(block.input) });
          toolNames.set(block.id, block.name);
          break;
        }
        case "tool_result": {
          if (message.role !== "user") {
            throw ApiError.badRequest("`tool_result` blocks are only allowed in user messages.", {
              code: "invalid_request",
              param: "messages",
            });
          }
          const result: InternalMessage = {
            role: "tool",
            text: toolResultText(block.content),
            toolCallId: block.tool_use_id,
          };
          const name = toolNames.get(block.tool_use_id);
          if (name !== undefined) result.name = name;
          toolResults.push(result);
          break;
        }
        default:
          break;
      }
    }

    const text = textParts.filter((part) => part.length > 0).join("\n\n");

    if (message.role === "assistant") {
      if (text.length > 0 || toolCalls.length > 0) {
        const assistant: InternalMessage = { role: "assistant", text };
        if (toolCalls.length > 0) assistant.toolCalls = toolCalls;
        messages.push(assistant);
      }
    } else if (text.length > 0 || attachments.length > 0) {
      const user: InternalMessage = { role: "user", text };
      if (attachments.length > 0) user.attachments = attachments;
      messages.push(user);
    }

    messages.push(...toolResults);
  }

  const tools: ToolDefinition[] = (body.tools ?? []).map((tool) => {
    const definition: ToolDefinition = { name: tool.name, parameters: tool.input_schema };
    if (tool.description !== undefined) definition.description = tool.description;
    return definition;
  });

  const reasoning = reasoningFromThinking(body.thinking) ?? reasoningFromEffort(body.reasoning_effort);

  const request: InternalRequest = {
    surface: ANTHROPIC_MESSAGES_SURFACE,
    model: options.model,
    messages,
    stream: body.stream === true,
    tools,
  };

  if (options.variant !== undefined) request.variant = options.variant;
  if (options.conversationKey !== undefined) request.conversationKey = options.conversationKey;
  if (options.agent !== undefined) request.agent = options.agent;
  if (reasoning !== undefined) request.reasoning = reasoning;
  if (body.temperature !== undefined) request.temperature = body.temperature;
  if (body.top_p !== undefined) request.topP = body.top_p;
  if (body.max_tokens !== undefined) request.maxTokens = body.max_tokens;
  if (body.stop_sequences !== undefined && body.stop_sequences.length > 0) request.stop = body.stop_sequences;
  const toolChoice = mapToolChoice(body.tool_choice);
  if (toolChoice !== undefined) request.toolChoice = toolChoice;
  if (body.metadata !== undefined) request.metadata = { ...body.metadata };

  return request;
}

// ------------------------------------------------------ response shaping ---

/**
 * Build an in-stream Anthropic error frame.
 *
 * The HTTP status is already committed once streaming starts, so the rate-limit
 * hint travels in the frame as the non-standard `retry_after_ms` field.
 */
function anthropicErrorFrame(error: ApiError): Record<string, unknown> {
  const body = toAnthropicError(error) as unknown as Record<string, unknown>;
  if (error.retryAfterMs !== undefined && error.retryAfterMs > 0) {
    body["retry_after_ms"] = error.retryAfterMs;
  }
  return body;
}

function newMessageId(): string {
  return `msg_${randomBytes(12).toString("hex")}`;
}

/** Deterministic base64 signature for the gateway-generated thinking block. */
function thinkingSignature(id: string): string {
  return Buffer.from(`opencode-api:${id}`).toString("base64");
}

/**
 * Subject of the gateway thinking signature.
 *
 * The upstream assistant message id is preferred so the streamed and buffered
 * paths agree for the same turn; the gateway message id is the fallback when the
 * upstream did not report one.
 */
function thinkingSignatureSubject(assistantMessageId: string, messageId: string): string {
  return assistantMessageId.length > 0 ? assistantMessageId : messageId;
}

function usagePayload(usage: Usage): AnthropicUsagePayload {
  return {
    input_tokens: usage.inputTokens,
    // Anthropic counts thinking tokens inside `output_tokens`.
    output_tokens: usage.outputTokens + usage.reasoningTokens,
    cache_creation_input_tokens: usage.cacheWriteTokens,
    cache_read_input_tokens: usage.cacheReadTokens,
  };
}

function mapStopReason(finishReason: FinishReason, calls: ToolCall[], toolsOffered: boolean): AnthropicStopReason {
  if (calls.length > 0 && toolsOffered) return "tool_use";
  switch (finishReason) {
    case "length":
      return "max_tokens";
    case "tool_calls":
      return "tool_use";
    case "content_filter":
      return "refusal";
    case "stop":
    case "error":
    case "cancelled":
    default:
      return "end_turn";
  }
}

/** Parse model-supplied tool arguments into the JSON object Anthropic expects. */
function parseToolInput(raw: string): Record<string, unknown> {
  try {
    const parsed: unknown = JSON.parse(raw);
    if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>;
    }
  } catch {
    /* fall through to the empty object */
  }
  return {};
}

function reasoningRequested(request: InternalRequest, fromUpstream: boolean): boolean {
  if (request.reasoning?.enabled === true && request.reasoning.disabled !== true) return true;
  return fromUpstream;
}

/** Build the non-streaming Anthropic response payload. */
export function renderAnthropicMessage(
  collected: CollectedCompletion,
  request: InternalRequest,
): AnthropicMessageResponse {
  const id = newMessageId();
  const content: AnthropicContentBlock[] = [];

  if (collected.reasoning.length > 0 && reasoningRequested(request, collected.reasoningEnabled)) {
    content.push({
      type: "thinking",
      thinking: collected.reasoning,
      signature: thinkingSignature(thinkingSignatureSubject(collected.messageId, id)),
    });
  }
  if (collected.text.length > 0) {
    content.push({ type: "text", text: collected.text });
  }
  for (const call of collected.calls) {
    content.push({ type: "tool_use", id: call.id, name: call.name, input: parseToolInput(call.arguments) });
  }

  return {
    id,
    type: "message",
    role: "assistant",
    model: collected.model.length > 0 ? collected.model : request.model,
    content,
    stop_reason: mapStopReason(collected.finishReason, collected.calls, request.tools.length > 0),
    stop_sequence: null,
    usage: usagePayload(collected.usage),
    x_opencode: {
      session_id: collected.sessionId,
      agent: collected.agent,
      variant: collected.variant ?? null,
      reused_session: collected.reusedSession,
      native_tool_calls: collected.nativeTools.length,
    },
  };
}

// ------------------------------------------------------------- streaming ---

function headerValue(request: FastifyRequest, name: string): string | undefined {
  const value = request.headers[name];
  if (typeof value === "string" && value.length > 0) return value;
  if (Array.isArray(value) && typeof value[0] === "string" && value[0].length > 0) return value[0];
  return undefined;
}

/**
 * Stream one completion as Anthropic SSE.
 *
 * The response head is written lazily, on the first frame: a failure raised
 * before any frame was emitted is rethrown so Fastify's global error handler can
 * still answer with a proper HTTP status.
 */
async function streamAnthropicMessage(
  reply: FastifyReply,
  ctx: AppContext,
  request: InternalRequest,
  signal: AbortSignal,
): Promise<FastifyReply> {
  const writer = new SseWriter(reply);
  ctx.metrics.activeStreams.inc({ surface: ANTHROPIC_MESSAGES_SURFACE });

  let opened = false;
  try {
    const id = newMessageId();
    let model = request.model;
    let assistantMessageId = "";
    let index = 0;
    let openIndex = -1;
    let openKind: "thinking" | "text" | null = null;
    let textStarted = false;
    let reasoningEnabled = request.reasoning?.enabled === true && request.reasoning.disabled !== true;
    let finishReason: FinishReason = "stop";
    let usage: Usage = { ...EMPTY_USAGE };
    const calls: ToolCall[] = [];

    const send = (payload: string | object, event: string): void => {
      if (!opened) {
        writer.open();
        opened = true;
      }
      writer.send(payload, event);
    };

    const openThinking = (): void => {
      openIndex = index;
      index += 1;
      openKind = "thinking";
      send({ type: "content_block_start", index: openIndex, content_block: { type: "thinking", thinking: "" } }, "content_block_start");
    };

    const openText = (): void => {
      openIndex = index;
      index += 1;
      openKind = "text";
      textStarted = true;
      send({ type: "content_block_start", index: openIndex, content_block: { type: "text", text: "" } }, "content_block_start");
    };

    const closeOpen = (): void => {
      if (openKind === null) return;
      if (openKind === "thinking") {
        send(
          {
            type: "content_block_delta",
            index: openIndex,
            delta: {
              type: "signature_delta",
              signature: thinkingSignature(thinkingSignatureSubject(assistantMessageId, id)),
            },
          },
          "content_block_delta",
        );
      }
      send({ type: "content_block_stop", index: openIndex }, "content_block_stop");
      openKind = null;
      openIndex = -1;
    };

    const stream = ctx.completion.run(request, completionDeps(ctx), { signal });

    try {
      for await (const event of stream) {
        switch (event.kind) {
          case "start": {
            model = event.model.length > 0 ? event.model : model;
            assistantMessageId = event.messageId;
            reasoningEnabled = reasoningEnabled || event.reasoningEnabled;
            send(
              {
                type: "message_start",
                message: {
                  id,
                  type: "message",
                  role: "assistant",
                  model,
                  content: [],
                  stop_reason: null,
                  stop_sequence: null,
                  usage: { input_tokens: 0, output_tokens: 0 },
                },
              },
              "message_start",
            );
            break;
          }
          case "reasoning_delta": {
            if (!reasoningEnabled) break;
            if (openKind !== "thinking") {
              closeOpen();
              openThinking();
            }
            send(
              { type: "content_block_delta", index: openIndex, delta: { type: "thinking_delta", thinking: event.text } },
              "content_block_delta",
            );
            break;
          }
          case "reasoning_end": {
            // Step-scoped: a step ending does not end the turn, so the thinking
            // block stays open until another kind starts or the turn ends. It
            // carries the upstream assistant id when it is known, so adopt it
            // before a later block change closes the thinking block.
            if (event.messageId !== undefined && event.messageId.length > 0) {
              assistantMessageId = event.messageId;
            }
            break;
          }
          case "text_delta": {
            if (openKind !== "text") {
              closeOpen();
              openText();
            }
            send(
              { type: "content_block_delta", index: openIndex, delta: { type: "text_delta", text: event.text } },
              "content_block_delta",
            );
            break;
          }
          case "text_end": {
            // Step-scoped: a step ending does not end the turn, so the text block
            // stays open until another kind starts or the turn ends. Adopt the
            // upstream assistant id as soon as the event reports it, so the
            // thinking signature subject matches the buffered path.
            if (event.messageId !== undefined && event.messageId.length > 0) {
              assistantMessageId = event.messageId;
            }
            break;
          }
          case "tool_calls": {
            calls.push(...event.calls);
            break;
          }
          case "usage": {
            usage = event.usage;
            break;
          }
          case "end": {
            finishReason = event.finishReason;
            usage = event.usage;
            // A turn that surfaced no upstream id in `start` may report it here;
            // keep the thinking signature subject aligned with the buffered path.
            if (event.messageId.length > 0) assistantMessageId = event.messageId;
            break;
          }
          case "error": {
            if (!opened) throw event.error;
            send(anthropicErrorFrame(event.error), "error");
            return reply;
          }
          default:
            break;
        }
      }
    } catch (error) {
      if (!opened) throw error;
      send(anthropicErrorFrame(toApiError(error, "OpenCode completion failed.")), "error");
      return reply;
    }

    closeOpen();
    // Anthropic always carries a text block; emit an empty one for tool-only turns.
    if (!textStarted) {
      openText();
      closeOpen();
    }

    for (const call of calls) {
      const blockIndex = index;
      index += 1;
      send(
        {
          type: "content_block_start",
          index: blockIndex,
          content_block: { type: "tool_use", id: call.id, name: call.name, input: {} },
        },
        "content_block_start",
      );
      send(
        {
          type: "content_block_delta",
          index: blockIndex,
          delta: { type: "input_json_delta", partial_json: JSON.stringify(parseToolInput(call.arguments)) },
        },
        "content_block_delta",
      );
      send({ type: "content_block_stop", index: blockIndex }, "content_block_stop");
    }

    send(
      {
        type: "message_delta",
        delta: {
          stop_reason: mapStopReason(finishReason, calls, request.tools.length > 0),
          stop_sequence: null,
        },
        usage: {
          // Anthropic counts thinking tokens inside `output_tokens`.
          output_tokens: usage.outputTokens + usage.reasoningTokens,
          input_tokens: usage.inputTokens,
          cache_read_input_tokens: usage.cacheReadTokens,
          cache_creation_input_tokens: usage.cacheWriteTokens,
        },
      },
      "message_delta",
    );
    send({ type: "message_stop" }, "message_stop");

    return reply;
  } finally {
    if (opened) writer.close();
    ctx.metrics.activeStreams.dec({ surface: ANTHROPIC_MESSAGES_SURFACE });
  }
}

// ------------------------------------------------------------ register ---

export function registerAnthropicMessageRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.post("/v1/messages", async (request, reply) => {
    const abort = createDisconnectSignal(request, reply);
    try {
      const body = parseAnthropicMessagesBody(request.body);
      const resolved = await ctx.models.resolve(body.model);

      const options: ToInternalOptions = { ctx, signal: abort.signal, model: resolved.canonical };
      if (resolved.variant !== undefined) options.variant = resolved.variant;
      const conversationKey = headerValue(request, "x-conversation-id");
      if (conversationKey !== undefined) options.conversationKey = conversationKey;
      const agent = headerValue(request, "x-opencode-agent");
      if (agent !== undefined) options.agent = agent;

      const internal = await toInternalRequest(body, options);

      if (internal.stream) {
        return await streamAnthropicMessage(reply, ctx, internal, abort.signal);
      }

      const collected = await ctx.completion.collect(internal, completionDeps(ctx), { signal: abort.signal });
      return reply.status(200).send(renderAnthropicMessage(collected, internal));
    } finally {
      abort.dispose();
    }
  });
}
