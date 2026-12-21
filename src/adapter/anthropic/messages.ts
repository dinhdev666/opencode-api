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
import type { FastifyInstance, FastifyReply } from "fastify";
import { z } from "zod";

import { completionDeps, type AppContext } from "../../context.js";
import { requestKeyFingerprint } from "../../auth.js";
import { ApiError, toAnthropicError, toApiError } from "../../errors.js";
import { createDisconnectSignal } from "../../http/disconnect.js";
import { SseWriter, combineStreamSignal, sseWriterOptions } from "../../http/sse.js";
import {
  assertEncodedSourceValid,
  createMediaBudget,
  describeUrl,
  resolveAttachments,
  type MediaBudget,
  type MediaSource,
  type OmittedAttachment,
} from "../../media/resolve.js";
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
import { headerValue } from "../common/http.js";
import {
  mediaMarker,
  mediaSourceFromUrl,
  recordAttachmentOmission,
} from "../common/media.js";
import { reasoningFromEffort, reasoningFromThinking } from "../common/reasoning.js";
import { stripNullFields } from "../common/request.js";
import { normaliseStopSequences, StopSequenceFilter } from "../common/stop.js";

/**
 * Payload of a base64 `data:` URI, or `undefined` for any other URL.
 *
 * Schemes are case-insensitive, which is why this is not a `startsWith`, and
 * `count_tokens` needs the payload to charge the bytes `/v1/messages` will
 * attach.
 */
const DATA_URI_PAYLOAD = /^data:[^,]*;base64,([\s\S]*)$/i;

/** Metrics label used by this surface. */
const ANTHROPIC_MESSAGES_SURFACE = "anthropic.messages";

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

/**
 * Current Anthropic document source that carries inline content blocks.
 *
 * The wire contract allows a string or an array of `text`/`image` blocks. The
 * gateway can fold text into the prompt but has no place to attach an image
 * nested inside a document source, so only the text forms are accepted rather
 * than silently dropping the image.
 */
const contentSourceTextSchema = z.object({
  type: z.literal("text"),
  text: z.string(),
  cache_control: cacheControlSchema,
});

const contentSourceSchema = z.object({
  type: z.literal("content"),
  content: z.union([z.string(), z.array(contentSourceTextSchema)]),
});

const imageBlockSchema = z.object({
  type: z.literal("image"),
  source: z.union([base64SourceSchema, urlSourceSchema]),
  cache_control: cacheControlSchema,
});

const documentBlockSchema = z.object({
  type: z.literal("document"),
  source: z.union([base64SourceSchema, urlSourceSchema, textSourceSchema, contentSourceSchema]),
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

/**
 * Requested tool choice.
 *
 * `disable_parallel_tool_use` is part of the Anthropic contract on the `auto`,
 * `any` and `tool` variants; it maps onto `InternalRequest.parallelToolCalls`.
 */
const toolChoiceSchema = z.discriminatedUnion("type", [
  z.object({ type: z.literal("auto"), disable_parallel_tool_use: z.boolean().optional() }),
  z.object({ type: z.literal("any"), disable_parallel_tool_use: z.boolean().optional() }),
  z.object({ type: z.literal("none") }),
  z.object({ type: z.literal("tool"), name: z.string(), disable_parallel_tool_use: z.boolean().optional() }),
]);

const thinkingSchema = z.object({
  // `adaptive` is the current Anthropic spelling for "let the model decide how
  // much to think". The gateway maps it onto the medium effort bucket.
  type: z.enum(["enabled", "disabled", "adaptive"]),
  // The real API requires an integer budget; a negative or fractional value used
  // to reach the orchestrator unchanged.
  budget_tokens: z.number().int().min(1).optional(),
  /** Non-standard convenience alias mapped by `reasoningFromThinking()`. */
  effort: z.string().optional(),
});

/**
 * Anthropic `output_config`: the current shape of a thinking-effort request.
 *
 * `effort` is mapped through `reasoningFromEffort()` only when `thinking` is
 * absent, so the older `thinking` spelling keeps winning exactly as before;
 * `format` becomes the same `InternalRequest.responseFormat` the OpenAI
 * surfaces use, which renders a JSON-output section into the prompt.
 */
const outputConfigSchema = z.object({
  effort: z.string().optional(),
  format: z
    .object({
      type: z.enum(["text", "json_object", "json_schema"]),
      schema: z.record(z.string(), z.unknown()).optional(),
    })
    .optional(),
});

/** Request schema of `POST /v1/messages`. */
const anthropicMessageBaseSchema = z.object({
  model: z.string().min(1),
  messages: z.array(messageSchema).min(1),
  // Anthropic requires a positive integer; `0` and negative values used to be
  // accepted and reached the orchestrator unchanged.
  max_tokens: z.number().int().min(1),
  system: systemSchema.optional(),
  stream: z.boolean().optional(),
  // The real Messages API accepts `[0, 1]` and answers `400 invalid_request_error`
  // outside it; an unbounded value used to run as a normal completion.
  temperature: z.number().min(0).max(1).optional(),
  top_p: z.number().min(0).max(1).optional(),
  /** Accepted and ignored: OpenCode has no top-k sampler control. */
  top_k: z.number().optional(),
  stop_sequences: z.array(z.string()).optional(),
  metadata: z.object({ user_id: z.string().optional() }).optional(),
  tools: z.array(toolSchema).optional(),
  tool_choice: toolChoiceSchema.optional(),
  thinking: thinkingSchema.optional(),
  /**
   * Current Anthropic spelling for a thinking-effort request. `effort` is
   * mapped through `reasoningFromEffort()` when `thinking` is absent, and
   * `format` (with an optional `schema`) becomes `InternalRequest.responseFormat`.
   */
  output_config: outputConfigSchema.optional(),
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

const anthropicMessagesSchema = anthropicMessageBaseSchema;

/** Request schema of `POST /v1/messages/count_tokens` (`max_tokens` optional). */
const anthropicCountTokensSchema = anthropicMessageBaseSchema.extend({
  max_tokens: z.number().int().min(1).optional(),
});

export type AnthropicMessagesBody = z.infer<typeof anthropicMessagesSchema>;
export type AnthropicCountTokensBody = z.infer<typeof anthropicCountTokensSchema>;
/** Superset body accepted by the shared normaliser. */
export type AnthropicRequestInput = AnthropicCountTokensBody;
type ContentBlock = z.infer<typeof contentBlockSchema>;
type MediaBlock = Extract<ContentBlock, { type: "audio" | "document" | "image" | "video" }>;
type ToolResultContent = z.infer<typeof toolResultContentSchema>;
/** Image/document blocks nested in a `tool_result` content array. */
type ToolResultMediaBlock = Extract<ContentBlock, { type: "image" | "document" }>;
type ToolResultBlock = Extract<ContentBlock, { type: "tool_result" }>;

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
  /** True when the turn was cancelled (the upstream reported `cancelled`). */
  interrupted: boolean;
  /**
   * Generation knobs the caller supplied that the agent loop owns.
   *
   * The Anthropic surface accepts `temperature`, `top_p`, `max_tokens` and
   * `service_tier` for client compatibility and cannot apply any of them, so
   * they are named here instead of being dropped silently — the same guarantee
   * the OpenAI surfaces give through `x_opencode.unapplied`. Omitted when empty.
   */
  unapplied?: string[];
  /** Delimiters the adapter applied to the visible text, when the request named any. */
  stop?: string[];
  /** Spend the provider reported for the turn; omitted when it reported none. */
  cost?: number;
  /** Model the caller requested when a pre-output fallback answered instead. */
  fallback_from?: string;
  fallback_attempts?: number;
  /**
   * What actually happened to the caller's thinking request.
   *
   * The OpenAI surfaces report `x_opencode.reasoning.{enabled,note}`, but this is
   * the surface Anthropic SDKs use for `thinking`: without it a request whose
   * thinking block could not be honoured (no variants, reasoning disabled by
   * configuration, an effort the model does not expose) looked identical to one
   * that was. Purely additive to the non-standard extension object.
   */
  reasoning?: {
    requested: boolean;
    enabled: boolean;
    /** Effective thinking-effort variant, when one was selected. */
    effort?: string;
    /** Why reasoning is off, when the orchestrator explained it. */
    note?: string;
  };
}

/**
 * Generation knobs this gateway accepts for client compatibility but cannot
 * apply, in the order the reference documents them.
 *
 * Read from the normalised request rather than the raw body so the buffered and
 * the streamed path agree by construction, and `/v1/messages/count_tokens` uses
 * the same helper so the two endpoints cannot report a different list for the
 * same body — the count request schema accepts those fields too, and silently
 * dropping them there was the same accept-and-ignore defect this list exists to
 * expose.
 */
export function unappliedGenerationKnobs(request: InternalRequest): string[] {
  const unapplied: string[] = [];
  if (request.temperature !== undefined) unapplied.push("temperature");
  if (request.topP !== undefined) unapplied.push("top_p");
  if (request.maxTokens !== undefined) unapplied.push("max_tokens");
  if (request.serviceTier !== undefined) unapplied.push("service_tier");
  return unapplied;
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
  /**
   * Request-level media budget. Every media block of the request (including the
   * `image`/`document` blocks nested in a `tool_result`) shares it, so the
   * attachment caps bound the work before anything is fetched.
   */
  budget?: MediaBudget;
}

/**
 * Optional top-level fields for which an explicit `null` means "unset".
 *
 * Anthropic SDKs and the proxies in front of them serialise an untouched option
 * as `null`, and the real API accepts that; zod rejects `null` for a plain
 * `.optional()`, so without this the same request that `/v1/chat/completions`
 * accepts (every surface strips these through `stripNullFields()` in
 * `src/adapter/common/request.ts`) was answered `400 invalid_request` here.
 * Required fields (`model`, `messages`) and per-message `content` are
 * deliberately absent: a `null` there is a genuine defect.
 */
const NULL_MEANS_UNSET_FIELDS: ReadonlySet<string> = new Set([
  "max_tokens",
  "system",
  "stream",
  "temperature",
  "top_p",
  "top_k",
  "stop_sequences",
  "metadata",
  "tools",
  "tool_choice",
  "thinking",
  "output_config",
  "reasoning_effort",
  "service_tier",
  "container",
  "mcp_servers",
]);

function parseOrThrow<S extends z.ZodType>(schema: S, body: unknown, label: string): z.output<S> {
  const parsed = schema.safeParse(stripNullFields(body, NULL_MEANS_UNSET_FIELDS));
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

/**
 * Reject a `thinking` block the real API would reject.
 *
 * `type: "enabled"` requires an integer `budget_tokens`; the non-standard
 * `effort` alias stays exempt because it is the gateway's own convenience
 * spelling. `docs/API.md` §4 documents this rule.
 */
function assertThinkingBudget(
  thinking: AnthropicRequestInput["thinking"],
  maxBudgetTokens: number | undefined,
): void {
  if (thinking === undefined || thinking.type !== "enabled") return;
  if (thinking.budget_tokens === undefined && thinking.effort === undefined) {
    throw ApiError.badRequest(
      "`thinking.type: \"enabled\"` requires an integer `budget_tokens` (or the non-standard `effort` alias).",
      { code: "invalid_request", param: "thinking.budget_tokens" },
    );
  }
  // Optional deployment policy: the budget is only consumed as an effort bucket, so
  // a huge value is accepted as `max` (and perturbs the sticky-session key) unless
  // the operator caps it. `0`/unset keeps the previous accept-anything behaviour.
  if (
    maxBudgetTokens !== undefined &&
    maxBudgetTokens > 0 &&
    thinking.budget_tokens !== undefined &&
    thinking.budget_tokens > maxBudgetTokens
  ) {
    throw ApiError.badRequest(
      `\`thinking.budget_tokens\` is ${thinking.budget_tokens}, above the ${maxBudgetTokens} this deployment allows.`,
      { code: "invalid_request", param: "thinking.budget_tokens" },
    );
  }
}

/**
 * True when the caller asked for adaptive thinking without pinning an effort
 * on the `thinking` object itself.
 *
 * In the current Anthropic API adaptive thinking is steered by
 * `output_config.effort`, so that value refines the medium default
 * `reasoningFromThinking()` produces. An explicit `thinking.effort` or
 * `budget_tokens` still wins, exactly like the documented `thinking` precedence
 * over `output_config` for the older spellings.
 */
function adaptiveUsesOutputEffort(thinking: AnthropicRequestInput["thinking"]): boolean {
  if (thinking === undefined || thinking.type.toLowerCase() !== "adaptive") return false;
  if (thinking.budget_tokens !== undefined) return false;
  return thinking.effort === undefined || thinking.effort.trim() === "";
}

/** Image and document blocks carried by a `tool_result` content array. */
function toolResultMediaBlocks(content: ToolResultContent | undefined): ToolResultMediaBlock[] {
  if (content === undefined || typeof content === "string") return [];
  return content.filter(
    (block): block is ToolResultMediaBlock => block.type === "image" || block.type === "document",
  );
}

/**
 * Render the textual part of a `tool_result`.
 *
 * `resolved` holds one entry per media block, in declaration order: a resolved
 * `Attachment` contributes its MIME placeholder (the bytes themselves ride on the
 * user turn), and a string — an inline-text document, or the placeholder used
 * when resolution is switched off — contributes its own text.
 */
function toolResultText(content: ToolResultContent | undefined, resolved: readonly (Attachment | string)[]): string {
  if (content === undefined) return "";
  if (typeof content === "string") return content;
  const parts: string[] = [];
  let cursor = 0;
  for (const block of content) {
    if (block.type === "text") {
      parts.push(block.text);
      continue;
    }
    const value = resolved[cursor];
    cursor += 1;
    if (typeof value === "string") parts.push(value);
    else parts.push(mediaPlaceholder(block));
  }
  return parts.join("\n");
}

/** Prefix a failed `tool_result` so the model can tell a failure from a success. */
function withToolError(label: boolean, text: string): string {
  if (!label) return text;
  return text.length > 0 ? `[tool error]\n${text}` : "[tool error]";
}

/**
 * Render a `url` source as a prompt hint without copying its credentials.
 *
 * `describeUrl()` keeps host plus pathname only, dropping the `user:password@`
 * userinfo and the query string a signed URL carries: the download never sends
 * either, so echoing them into the prompt would leak a secret the request never
 * used (P-07). Only an `http(s)` URL has such an authority — a `data:` URI's
 * "pathname" is its whole payload — and a URL the parser rejects has no usable
 * hint at all, so both fall back to the block type alone.
 */
function urlPlaceholderHint(url: string): string {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    return "";
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return "";
  return describeUrl(parsed);
}

/** The placeholder text a media block contributes when its bytes are not sent. */
function mediaPlaceholder(block: MediaBlock): string {
  const source = block.source;
  const hint =
    source.type === "url"
      ? urlPlaceholderHint(source.url)
      : source.type === "base64"
        ? source.media_type
        : source.type === "text"
          ? (source.media_type ?? "")
          : "";
  return mediaMarker(block.type, hint);
}

/**
 * Folded text of an inline-text document block, or `undefined` for a document
 * whose bytes must be resolved as media.
 *
 * Covers both Anthropic inline document sources: `type: "text"` (`data`) and
 * the newer `type: "content"` (`content` as a string or an array of text
 * blocks). `title` and `context` are prepended to the folded body exactly as
 * they already were for the `text` source, so the two spellings produce the
 * same prompt and the same `count_tokens` estimate.
 */
function inlineDocumentText(block: Extract<ContentBlock, { type: "document" }>): string | undefined {
  const source = block.source;
  const body =
    source.type === "text"
      ? source.data
      : source.type === "content"
        ? typeof source.content === "string"
          ? source.content
          : source.content.map((part) => part.text).join("\n")
        : undefined;
  if (body === undefined) return undefined;
  return [block.title, block.context, body]
    .filter((part): part is string => typeof part === "string" && part.length > 0)
    .join("\n");
}

/**
 * The resolvable source of a media block.
 *
 * Returns nothing for a block that carries no bytes (`document` with a `text`
 * or `content` source), which is rendered as text instead of being fetched.
 */
function mediaSourceOf(block: MediaBlock): MediaSource | undefined {
  const source = block.source;
  if (source.type === "base64") return { base64: source.data, mime: source.media_type };
  // README.md documents `source.url` as "a `data:` URI or an `http(s)://` URL";
  // the shared helper keeps a data URI on the inline path.
  if (source.type === "url") return mediaSourceFromUrl(source.url);
  return undefined;
}

/**
 * True when a content block carries media rather than text.
 *
 * Only the `user` turn forwards attachments upstream, so this is what the
 * role check below counts and what `resolveBlockMedia()` schedules.
 */
function isMediaBlock(
  block: ContentBlock,
): block is MediaBlock & { type: "image" | "document" | "audio" | "video" } {
  return block.type === "image" || block.type === "document" || block.type === "audio" || block.type === "video";
}

/** Where one media block of a message lands in the resolved arrays. */
type MediaSlot =
  | { readonly kind: "media"; readonly block: MediaBlock; readonly mediaIndex: number }
  | {
      readonly kind: "nested";
      readonly block: ToolResultMediaBlock;
      readonly resultIndex: number;
      readonly nestedIndex: number;
    };

/**
 * Media blocks of one message in the order the request budget admits them.
 *
 * Top-level `image`/`document`/`audio`/`video` blocks come first, then the
 * `image`/`document` blocks nested in each `tool_result`, each group in
 * declaration order. `resolveBlockMedia()` schedules sources in this order and
 * `estimateMediaTokens()` charges them in the same order, so the count path
 * omits exactly the blocks `/v1/messages` omits once the attachment-count
 * budget is spent. An inline-text document is not listed: it carries text
 * rather than bytes and never claims a budget slot.
 */
function scheduleMessageMedia(content: readonly ContentBlock[]): MediaSlot[] {
  const slots: MediaSlot[] = [];
  let mediaIndex = 0;
  for (const block of content) {
    if (!isMediaBlock(block)) continue;
    slots.push({ kind: "media", block, mediaIndex });
    mediaIndex += 1;
  }
  let resultIndex = 0;
  for (const block of content) {
    if (block.type !== "tool_result") continue;
    if (typeof block.content !== "string" && block.content !== undefined) {
      let nestedIndex = 0;
      for (const nested of block.content) {
        if (nested.type !== "image" && nested.type !== "document") continue;
        slots.push({ kind: "nested", block: nested, resultIndex, nestedIndex });
        nestedIndex += 1;
      }
    }
    resultIndex += 1;
  }
  return slots;
}

/**
 * Reject block/role combinations the Anthropic contract forbids.
 *
 * Runs as a pure pass over every message before any media block is resolved.
 * A `tool_result` carrying media on the wrong role used to be downloaded (and
 * charged to the attachment budget) before the block loop rejected it, and
 * media on an earlier valid message was fetched before a later message's role
 * was inspected. Both are 400s that must not cause outbound work (I-01).
 */
function assertMessageRoles(message: AnthropicRequestInput["messages"][number]): void {
  if (typeof message.content === "string") return;
  if (message.role !== "user" && message.content.some(isMediaBlock)) {
    throw ApiError.badRequest(
      `Media content blocks are only supported on \`user\` messages (received a \`${message.role}\` message).`,
      { code: "invalid_request", param: "messages" },
    );
  }
  for (const block of message.content) {
    if (block.type === "tool_use" && message.role !== "assistant") {
      throw ApiError.badRequest("`tool_use` blocks are only allowed in assistant messages.", {
        code: "invalid_request",
        param: "messages",
      });
    }
    if (block.type === "tool_result" && message.role !== "user") {
      throw ApiError.badRequest("`tool_result` blocks are only allowed in user messages.", {
        code: "invalid_request",
        param: "messages",
      });
    }
  }
}

/**
 * Resolve the media blocks of one message through the shared download pool.
 *
 * Every block that needs bytes is handed to one `resolveAttachments()` call, so
 * the downloads run through the request's bounded worker pool (four by default)
 * instead of one unbounded `Promise.all` per block, and the byte budget is
 * enforced before the pool dials a source. A block that needs no fetch — an
 * inline-text document, or any block when resolution is switched off — fills its
 * slot immediately and keeps its declaration position; a source the budget
 * refuses comes back in `omitted` and keeps the placeholder its slot was seeded
 * with, so an omitted block is announced rather than dropped.
 *
 * With `resolveMedia: false` (the `count_tokens` path) nothing is fetched or
 * decoded, but each source still claims its attachment-count slot from the
 * request budget and a source past the cap is reported as omitted exactly like
 * `/v1/messages` does: it keeps its placeholder and the omission metric is
 * recorded (B-27). The encoded payload of a source that did get a slot is
 * validated without decoding, so a payload `/v1/messages` refuses is refused
 * here too (P-19).
 */
async function resolveBlockMedia(
  content: readonly ContentBlock[],
  options: ToInternalOptions & { budget: MediaBudget },
): Promise<{ media: Array<Attachment | string>; toolResultMedia: Array<Array<Attachment | string>> }> {
  const mediaBlocks = content.filter(isMediaBlock);
  const toolResultBlocks = content.filter((block): block is ToolResultBlock => block.type === "tool_result");
  const nestedToolResultMedia = toolResultBlocks.map((block) => toolResultMediaBlocks(block.content));

  // Every slot starts as the placeholder it falls back to, so an omission or an
  // unfetchable source needs no special case when the results are mapped back.
  const media: Array<Attachment | string> = mediaBlocks.map((block) => mediaPlaceholder(block));
  const toolResultMedia: Array<Array<Attachment | string>> = nestedToolResultMedia.map((blocks) =>
    blocks.map((block) => mediaPlaceholder(block)),
  );

  // One attachment may use the whole request budget (the aggregate is enforced
  // by `resolveAttachments()`), but the count path needs the same per-item bound
  // to decide an encoded payload's fate without decoding it (P-19).
  const limitBytes = Math.min(
    options.ctx.config.maxAttachmentBytes,
    options.budget.maxBytes,
  );

  /**
   * One callback per scheduled fetch, in declaration order: it fills the slot the
   * block owns once the pool has resolved that source. `batchIndex` is the
   * position of the source in `sources`, which is the index
   * `resolveAttachments()` reports its omissions by.
   */
  const pending: Array<{ batchIndex: number; assign: (value: Attachment | string) => void }> = [];
  const sources: MediaSource[] = [];
  const schedule = (block: MediaBlock, assign: (value: Attachment | string) => void): void => {
    const inline = block.type === "document" ? inlineDocumentText(block) : undefined;
    if (inline !== undefined) {
      // Anthropic's inline document sources carry plain text, not bytes.
      assign(inline);
      return;
    }
    const source = mediaSourceOf(block);
    if (source === undefined) return;
    if (options.resolveMedia === false) {
      // The count path mirrors the count-cap side of `resolveAttachments()`:
      // claim a slot synchronously, in the same declaration order, and report a
      // block past the cap as omitted without inspecting it (a source past the
      // cap is never resolved, so an invalid payload there cannot fail the real
      // turn either). Only a source that got a slot is validated, without a
      // decode, against the encoded-payload rules `/v1/messages` enforces
      // (P-19).
      if (!options.budget.claimSlot()) {
        recordAttachmentOmission(options.ctx, { reason: "count" });
        return;
      }
      try {
        assertEncodedSourceValid(source, "messages", limitBytes);
      } catch (error) {
        options.budget.releaseSlot();
        throw error;
      }
      return;
    }
    pending.push({ batchIndex: sources.length, assign });
    sources.push(source);
  };

  // Top-level blocks first, then the ones nested in a `tool_result`, both in
  // declaration order: that is the order the slots were claimed in before the
  // pool, and it decides which block an exhausted count budget omits. The
  // order is defined once by `scheduleMessageMedia()`.
  for (const slot of scheduleMessageMedia(content)) {
    if (slot.kind === "media") {
      schedule(slot.block, (value) => {
        media[slot.mediaIndex] = value;
      });
    } else {
      schedule(slot.block, (value) => {
        const nested = toolResultMedia[slot.resultIndex];
        if (nested !== undefined) nested[slot.nestedIndex] = value;
      });
    }
  }

  const resolved =
    sources.length > 0
      ? await resolveAttachments(sources, options.ctx.config, {
          field: "messages",
          ...(options.signal !== undefined ? { signal: options.signal } : {}),
          ...(options.budget !== undefined ? { budget: options.budget } : {}),
          onOmit: (omission) => recordAttachmentOmission(options.ctx, omission),
        })
      : { attachments: [] as Attachment[], omitted: [] as OmittedAttachment[] };

  const omitted = new Set(resolved.omitted.map((entry) => entry.index));
  let attachmentIndex = 0;
  for (const entry of pending) {
    // An omitted source keeps the placeholder seeded above.
    if (omitted.has(entry.batchIndex)) continue;
    const attachment = resolved.attachments[attachmentIndex];
    attachmentIndex += 1;
    if (attachment !== undefined) entry.assign(attachment);
  }

  return { media, toolResultMedia };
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
 * Map `output_config.format` onto the internal JSON output request.
 *
 * `type: "text"` requests nothing, exactly like the OpenAI `text` format; a
 * `json_schema` format carries the caller's schema, which the prompt builder
 * renders into the `# Response format` section. The gateway cannot enforce it,
 * which is why `docs/API.md` documents it as best-effort.
 */
function mapOutputFormat(
  config: AnthropicRequestInput["output_config"],
): InternalRequest["responseFormat"] {
  const format = config?.format;
  if (format === undefined || format.type === "text") return undefined;
  if (format.type === "json_object") return { type: "json_object" };
  return {
    type: "json_schema",
    ...(format.schema !== undefined ? { schema: format.schema } : {}),
  };
}

/**
 * Normalise a validated Anthropic body into the internal request model.
 *
 * Media blocks are resolved through `resolveAttachment()`; `tool_use` blocks
 * become assistant `toolCalls`; `tool_result` blocks become `role: "tool"`
 * messages; `system` text becomes a leading `system` message; `output_config`
 * contributes the thinking effort (when `thinking` is absent) and the JSON
 * output format. Fields the gateway cannot honour (`top_k`, `service_tier`,
 * `container`, `mcp_servers`) are accepted and ignored.
 */
export async function toInternalRequest(
  body: AnthropicRequestInput,
  options: ToInternalOptions,
): Promise<InternalRequest> {
  assertThinkingBudget(body.thinking, options.ctx.config.maxThinkingBudgetTokens);
  // Pure validation runs before any media is resolved: a request whose blocks
  // sit on the wrong role, or whose thinking/stop fields are invalid, must be
  // answered 400 without fetching media or spending the attachment budget
  // (I-01). Every message is inspected before the first download starts.
  for (const message of body.messages) assertMessageRoles(message);

  // Precedence is unchanged for the older spellings: the documented `thinking`
  // object wins, then the current `output_config.effort` spelling, then the
  // non-standard top-level `reasoning_effort` convenience alias. Adaptive
  // thinking carries no effort of its own, so `output_config.effort` refines
  // its medium default when present. `output_config.effort` is only evaluated
  // when it is actually consulted, so an invalid value next to an explicit
  // `thinking` object stays ignored exactly as before.
  const thinkingReasoning = reasoningFromThinking(body.thinking);
  let reasoning = thinkingReasoning;
  if (thinkingReasoning === undefined) {
    reasoning =
      reasoningFromEffort(body.output_config?.effort, "output_config.effort") ??
      reasoningFromEffort(body.reasoning_effort);
  } else if (adaptiveUsesOutputEffort(body.thinking)) {
    reasoning = reasoningFromEffort(body.output_config?.effort, "output_config.effort") ?? thinkingReasoning;
  }
  // `normaliseStopSequences()` drops an empty entry — one would match at
  // position 0 and truncate every turn — and bounds the entry count, the length
  // of one entry and the combined character count, because the streamed filter
  // scans every declared sequence on every delta. The caps and their error are
  // shared with the OpenAI surfaces.
  const stopSequences = normaliseStopSequences(body.stop_sequences, "stop_sequences");
  const tools: ToolDefinition[] = (body.tools ?? []).map((tool) => {
    const definition: ToolDefinition = { name: tool.name, parameters: tool.input_schema };
    if (tool.description !== undefined) definition.description = tool.description;
    return definition;
  });
  const responseFormat = mapOutputFormat(body.output_config);
  const toolChoice = mapToolChoice(body.tool_choice);

  const messages: InternalMessage[] = [];
  const systemText = systemToText(body.system);
  if (systemText.trim().length > 0) messages.push({ role: "system", text: systemText });

  const toolNames = new Map<string, string>();
  // One budget for the whole request: every media block — including the nested
  // tool_result ones — shares the attachment caps, and the count slot is claimed
  // synchronously so concurrent blocks can never all take the last slot.
  const budget =
    options.budget ??
    createMediaBudget({
      maxCount: options.ctx.config.maxAttachments,
      maxBytes: options.ctx.config.maxAttachmentBytes,
    });
  const scoped: ToInternalOptions & { budget: MediaBudget } = { ...options, budget };
  let hasConversationContent = false;

  for (const message of body.messages) {
    if (typeof message.content === "string") {
      // An empty literal carries nothing, exactly like an empty block array: it
      // must not become an empty prompt. Dropping it here lets the check below
      // reject a request whose messages are all empty.
      if (message.content.trim().length === 0) continue;
      messages.push({ role: message.role, text: message.content });
      hasConversationContent = true;
      continue;
    }

    const textParts: string[] = [];
    const attachments: Attachment[] = [];
    const toolCalls: ToolCall[] = [];
    const toolResults: InternalMessage[] = [];
    // Media carried by a tool_result rides on the user turn: that is the only
    // turn `collectAttachments` forwards upstream.
    const toolResultAttachments: Attachment[] = [];

    // Media resolution is the only asynchronous part of a message. Every block
    // that needs bytes goes through one pooled `resolveAttachments()` call, so
    // the downloads share the bounded pool instead of fanning out one request
    // per block, and the results are re-assembled in declaration order.
    const { media: resolvedMedia, toolResultMedia: resolvedToolResultMedia } = await resolveBlockMedia(
      message.content,
      scoped,
    );
    let mediaCursor = 0;
    let toolResultCursor = 0;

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
          // The block-role combination was validated before media resolution.
          toolCalls.push({ id: block.id, name: block.name, arguments: argumentsFromInput(block.input) });
          toolNames.set(block.id, block.name);
          break;
        }
        case "tool_result": {
          // The block-role combination was validated before media resolution.
          const nested = resolvedToolResultMedia[toolResultCursor] ?? [];
          toolResultCursor += 1;
          for (const value of nested) {
            if (typeof value !== "string") toolResultAttachments.push(value);
          }
          const result: InternalMessage = {
            role: "tool",
            text: withToolError(block.is_error === true, toolResultText(block.content, nested)),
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

    const text = textParts.filter((part) => part.trim().length > 0).join("\n\n");

    if (message.role === "assistant") {
      if (text.length > 0 || toolCalls.length > 0) {
        const assistant: InternalMessage = { role: "assistant", text };
        if (toolCalls.length > 0) assistant.toolCalls = toolCalls;
        messages.push(assistant);
        hasConversationContent = true;
      }
    } else if (text.length > 0 || attachments.length > 0 || toolResultAttachments.length > 0) {
      const user: InternalMessage = { role: "user", text };
      // Top-level media first, then tool-result media, both in declaration order.
      const carried = [...attachments, ...toolResultAttachments];
      if (carried.length > 0) user.attachments = carried;
      messages.push(user);
      hasConversationContent = true;
    }

    messages.push(...toolResults);
    if (toolResults.length > 0) hasConversationContent = true;
  }

  // Every declared message may be empty (no text, no media, no tool result), and
  // the normaliser silently deletes such a turn. That used to prompt the upstream
  // with an empty string and answer 200; the documented contract is
  // `400 invalid_request` (`docs/API.md` §4).
  if (!hasConversationContent) {
    throw ApiError.badRequest("At least one message must carry text, media or a tool result.", {
      code: "invalid_request",
      param: "messages",
    });
  }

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
  if (responseFormat !== undefined) request.responseFormat = responseFormat;
  if (body.temperature !== undefined) request.temperature = body.temperature;
  if (body.top_p !== undefined) request.topP = body.top_p;
  if (body.max_tokens !== undefined) request.maxTokens = body.max_tokens;
  // `unappliedGenerationKnobs()` reports `service_tier` and the OpenAI chat
  // adapter records it; without this assignment the documented entry could never
  // appear on this surface.
  if (body.service_tier !== undefined) request.serviceTier = body.service_tier;
  if (stopSequences.length > 0) request.stop = stopSequences;
  if (toolChoice !== undefined) request.toolChoice = toolChoice;
  // Anthropic's `disable_parallel_tool_use` maps onto the bridge's existing
  // parallel-call control. `none` has no such field (and no tool call at all).
  if (body.tool_choice !== undefined && body.tool_choice.type !== "none") {
    request.parallelToolCalls = body.tool_choice.disable_parallel_tool_use !== true;
  }
  if (body.metadata !== undefined) request.metadata = { ...body.metadata };

  return request;
}

/** Bytes per token charged for inline media by the `count_tokens` estimate. */
const MEDIA_BYTES_PER_TOKEN = 750;

/**
 * Decoded length of a base64 payload without decoding it.
 *
 * `count_tokens` must stay cheap: a 20 MiB attachment is ~27 MiB of base64 in
 * the request body, and decoding it only to count its size would double the
 * memory cost of the endpoint.
 */
function base64DecodedBytes(payload: string): number {
  const cleaned = payload.replace(/\s+/g, "");
  const withoutPadding = cleaned.replace(/={1,2}$/, "");
  return Math.floor((withoutPadding.length * 3) / 4);
}

/** Per-modality media token estimate of one Anthropic request. */
export interface AnthropicMediaTokenEstimate {
  /** Admitted media blocks that carry bytes or a URL (inline text documents excluded). */
  items: number;
  tokens: number;
  breakdown: {
    image: number;
    document: number;
    audio: number;
    video: number;
    total: number;
  };
}

/**
 * Prompt-token cost of the media blocks a request declares, with a
 * per-modality breakdown.
 *
 * The gateway cannot read image dimensions without downloading the media, which
 * `count_tokens` deliberately does not do. Instead every inline `base64` source
 * is charged `ceil(decodedBytes / 750)` — a documented per-byte constant — so a
 * large image no longer collapses to a ~5-token placeholder and the estimate
 * stays usable for pre-flight context checks. A `url` source stays a placeholder
 * because its size is unknown, *unless* it is a base64 `data:` URI: those bytes
 * are in the request, `/v1/messages` attaches them, and the two spellings of the
 * same image used to differ by an order of magnitude (213 vs 10 tokens).
 *
 * Inline-text documents (`source.type: "text"` or `"content"`) carry no bytes
 * here: they are folded into the prompt text and charged by the text estimate
 * instead, exactly like a text block. The `content` source's text form is thus
 * counted identically to the `text` source's `data` form.
 *
 * `budget` is the attachment-count budget of the estimate, walked in the same
 * declaration order as `resolveBlockMedia()`: each source claims a slot, and a
 * block past the cap is the one `/v1/messages` omits (it keeps only a
 * placeholder), so it is not charged as media here either (B-27). The count
 * endpoint passes a budget built from the same `maxAttachments` limit the real
 * turn uses. The byte side of the budget is not simulated: deciding it would
 * need the decoded bytes this endpoint deliberately never materialises.
 */
export function estimateMediaTokenBreakdown(
  body: AnthropicRequestInput,
  budget: MediaBudget = createMediaBudget({ maxCount: Number.MAX_SAFE_INTEGER, maxBytes: Number.MAX_SAFE_INTEGER }),
): AnthropicMediaTokenEstimate {
  const bytes: Record<"image" | "document" | "audio" | "video", number> = {
    image: 0,
    document: 0,
    audio: 0,
    video: 0,
  };
  let items = 0;
  const addSource = (kind: keyof typeof bytes, source: MediaSource): void => {
    if (source.base64 !== undefined) {
      bytes[kind] += base64DecodedBytes(source.base64);
      return;
    }
    if (source.dataUri === undefined) return;
    const dataUri = DATA_URI_PAYLOAD.exec(source.dataUri);
    if (dataUri?.[1] !== undefined) bytes[kind] += base64DecodedBytes(dataUri[1]);
  };

  for (const message of body.messages) {
    if (typeof message.content === "string") continue;
    for (const slot of scheduleMessageMedia(message.content)) {
      const source = mediaSourceOf(slot.block);
      if (source === undefined) continue;
      // Past the attachment-count cap: `/v1/messages` keeps only the
      // placeholder for this block, so only conversation text is charged.
      if (!budget.claimSlot()) continue;
      items += 1;
      addSource(slot.block.type, source);
    }
  }

  const toTokens = (value: number): number => (value === 0 ? 0 : Math.ceil(value / MEDIA_BYTES_PER_TOKEN));
  const breakdown = {
    image: toTokens(bytes.image),
    document: toTokens(bytes.document),
    audio: toTokens(bytes.audio),
    video: toTokens(bytes.video),
  };
  const tokens = breakdown.image + breakdown.document + breakdown.audio + breakdown.video;
  return { items, tokens, breakdown: { ...breakdown, total: tokens } };
}

/** Total media-token estimate; kept as the numeric helper existing callers use. */
export function estimateMediaTokens(body: AnthropicRequestInput, budget?: MediaBudget): number {
  return estimateMediaTokenBreakdown(body, budget).tokens;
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

/**
 * Deterministic base64 signature for the gateway-generated thinking block.
 *
 * The subject is the **gateway** message id, on both paths. The upstream
 * assistant message id is not usable as a shared subject: the streamed path has
 * to close the thinking block (`signature_delta` + `content_block_stop`) as soon
 * as the first text or tool block starts, and `runCompletion()` yields `start`
 * with an empty `messageId` before the upstream has reported one, so at that
 * point the id may still be unknown while the buffered aggregate always has it.
 * Signing with the upstream id therefore made the two paths disagree (P11); the
 * gateway id exists before the turn starts in both paths and is a property of
 * the response, not of the upstream, so it is the one subject both can agree on.
 */
function thinkingSignature(id: string): string {
  return Buffer.from(`opencode-api:${id}`).toString("base64");
}

function reasoningExtension(
  requested: boolean,
  enabled: boolean,
  variant: string | undefined,
  note: string | undefined,
): NonNullable<AnthropicOpenCodeExtension["reasoning"]> {
  return {
    requested,
    enabled,
    ...(variant !== undefined && variant !== "" ? { effort: variant } : {}),
    ...(note !== undefined && note !== "" ? { note } : {}),
  };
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
    case "error":
      // A failed turn is never reported as a normally finished one; the route
      // answers 502 (buffered) or an `error` event (streamed) before this runs.
      return null;
    case "cancelled":
    case "stop":
    default:
      return "end_turn";
  }
}

/**
 * Terminal stop reason.
 *
 * A caller-supplied sequence that ended the visible answer wins over the upstream
 * finish reason, so the streamed and buffered paths always agree.
 */
function stopReasonFor(
  matched: string | undefined,
  finishReason: FinishReason,
  calls: ToolCall[],
  toolsOffered: boolean,
): AnthropicStopReason {
  if (matched !== undefined) return "stop_sequence";
  return mapStopReason(finishReason, calls, toolsOffered);
}

/**
 * Apply `stop_sequences` to a complete assistant text.
 *
 * Shared by the buffered route and the streaming filter so both paths truncate
 * identically; when nothing matches the original text is returned unchanged.
 */
export function truncateAtStopSequence(
  text: string,
  sequences: readonly string[] | undefined,
): { text: string; stopSequence: string | null } {
  const filter = new StopSequenceFilter(sequences ?? []);
  const kept = `${filter.push(text)}${filter.finish()}`;
  return { text: kept, stopSequence: filter.matchedSequence ?? null };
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

/** Stable surrogate error for a turn the upstream reported as failed. */
function turnFailureError(): ApiError {
  return new ApiError(502, "upstream_error", "The OpenCode turn failed before it could complete.", {
    code: "upstream_error",
  });
}

/**
 * Build the non-streaming Anthropic response payload.
 *
 * `stopSequence` is the sequence that truncated `collected.text` (the route
 * applies the filter with `truncateAtStopSequence`), so the payload always agrees
 * with the streamed one; `null` means no sequence matched.
 */
function renderAnthropicMessage(
  collected: CollectedCompletion,
  request: InternalRequest,
  stopSequence: string | null = null,
): AnthropicMessageResponse {
  // A turn the upstream reported as failed is not a normal `end_turn`: the
  // caller must see a real error instead of a 200 carrying partial text.
  if (collected.finishReason === "error") {
    throw turnFailureError();
  }

  const id = newMessageId();
  const content: AnthropicContentBlock[] = [];
  const unapplied = unappliedGenerationKnobs(request);

  // The same gate as the streamed path, which emits `thinking` frames only when
  // the `start` event said `reasoningEnabled: true`. The buffered path used to
  // also render a thinking block whenever the request had asked for reasoning,
  // so a scripted runner producing `start(reasoningEnabled: false)` plus
  // reasoning events got a buffered block and no streamed one (B-26).
  if (collected.reasoning.length > 0 && collected.reasoningEnabled) {
    content.push({
      type: "thinking",
      thinking: collected.reasoning,
      signature: thinkingSignature(id),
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
    stop_reason: stopReasonFor(
      stopSequence ?? undefined,
      collected.finishReason,
      collected.calls,
      request.tools.length > 0,
    ),
    stop_sequence: stopSequence,
    usage: usagePayload(collected.usage),
    x_opencode: {
      session_id: collected.sessionId,
      agent: collected.agent,
      variant: collected.variant ?? null,
      reused_session: collected.reusedSession,
      native_tool_calls: collected.nativeTools.length,
      ...(collected.fallbackFrom === undefined ? {} : { fallback_from: collected.fallbackFrom }),
      ...(collected.fallbackAttempts === undefined ? {} : { fallback_attempts: collected.fallbackAttempts }),
      // `cancelled` is not a normal finish: the answer is incomplete, and the
      // caller needs to be able to tell that from a complete `end_turn`.
      interrupted: collected.finishReason === "cancelled",
      reasoning: reasoningExtension(
        request.reasoning !== undefined && request.reasoning.disabled !== true,
        collected.reasoningEnabled,
        collected.variant,
        collected.note,
      ),
      // The delimiters the adapter actually applied. `stop_sequences` truncation
      // happens after the upstream turn, so the upstream `usage` counts a longer
      // answer than the caller sees; naming the effective list makes that visible.
      ...(request.stop !== undefined && request.stop.length > 0 ? { stop: [...request.stop] } : {}),
      ...(unapplied.length > 0 ? { unapplied } : {}),
      ...(collected.cost !== undefined ? { cost: collected.cost } : {}),
    },
  };
}

// ------------------------------------------------------------- streaming ---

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
  requestId: string,
  keyFingerprint: string,
): Promise<FastifyReply> {
  const writer = new SseWriter(reply, sseWriterOptions(ctx.config));
  ctx.metrics.activeStreams.inc({ surface: ANTHROPIC_MESSAGES_SURFACE });
  // The writer observes its own socket: a dead reader aborts the upstream turn
  // even though the disconnect signal is the primary cancellation source.
  const runSignal = combineStreamSignal(signal, writer);

  let opened = false;
  try {
    const id = newMessageId();
    let model = request.model;
    /** Next content-block index; blocks are announced in arrival order. */
    let index = 0;
    let openIndex = -1;
    let openKind: "thinking" | "text" | null = null;
    let reasoningEnabled = false;
    /** Why reasoning is off, when the orchestrator explained it on `start`. */
    let reasoningNote: string | undefined;
    /** Effective thinking-effort variant the orchestrator selected, if any. */
    let reasoningEffort: string | undefined;
    let finishReason: FinishReason = "stop";
    let usage: Usage = { ...EMPTY_USAGE };
    /** Provider cost of the turn, when the terminal event carried one. */
    let cost: number | undefined;
    let fallbackFrom: string | undefined;
    let fallbackAttempts: number | undefined;
    const unapplied = unappliedGenerationKnobs(request);
    const calls: ToolCall[] = [];
    const stopFilter = new StopSequenceFilter(request.stop ?? []);
    // The streamed twins of `CollectedCompletion.text` / `.reasoning`: the
    // amount of each that has been adopted so far. A consolidated
    // `text_end` / `reasoning_end` is adopted only when it is longer than what
    // the deltas already produced (`docs/ARCHITECTURE.md` §4.3), and only the
    // suffix the stream has not seen yet is emitted.
    let textLength = 0;
    let reasoningLength = 0;

    const send = (payload: string | object, event: string): void => {
      if (!opened) {
        writer.open();
        opened = true;
      }
      writer.send(payload, event);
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
              signature: thinkingSignature(id),
            },
          },
          "content_block_delta",
        );
      }
      send({ type: "content_block_stop", index: openIndex }, "content_block_stop");
      openKind = null;
      openIndex = -1;
    };

    /**
     * Emit assistant text, opening the text block lazily.
     *
     * The block takes the next free index at the moment it is announced, which is
     * what the buffered route renders (`thinking`, then `text`, then `tool_use`):
     * upstream emits its thinking before the answer, so the announced order and
     * the buffered order agree. Text is never withheld to force that order — a
     * text-only turn would stop streaming and answer in one burst.
     */
    const sendText = (text: string): void => {
      if (text.length === 0) return;
      if (openKind !== "text") {
        closeOpen();
        openText();
      }
      send(
        { type: "content_block_delta", index: openIndex, delta: { type: "text_delta", text } },
        "content_block_delta",
      );
    };

    const openThinking = (): void => {
      openIndex = index;
      index += 1;
      openKind = "thinking";
      send(
        { type: "content_block_start", index: openIndex, content_block: { type: "thinking", thinking: "", signature: "" } },
        "content_block_start",
      );
    };

    const openText = (): void => {
      openIndex = index;
      index += 1;
      openKind = "text";
      send({ type: "content_block_start", index: openIndex, content_block: { type: "text", text: "" } }, "content_block_start");
    };

    /**
     * Announce the thinking block. It takes the next free index — index 0 when it
     * is the first block of the turn.
     */
    const openReasoning = (): void => {
      if (openKind === "thinking") return;
      closeOpen();
      openThinking();
    };

    const sendReasoning = (text: string): void => {
      if (text.length === 0) return;
      reasoningLength += text.length;
      if (!reasoningEnabled) return;
      if (openKind !== "thinking") {
        openReasoning();
      }
      send(
        { type: "content_block_delta", index: openIndex, delta: { type: "thinking_delta", thinking: text } },
        "content_block_delta",
      );
    };

    /**
     * Report a failure after the response head is committed.
     *
     * The partial answer is flushed and every open block is closed before the
     * terminal `error` frame, so a client can assemble what it received and is
     * not left with a content block it can never close.
     */
    const failStream = (error: ApiError): FastifyReply => {
      sendText(stopFilter.finish());
      closeOpen();
      send(anthropicErrorFrame(error), "error");
      return reply;
    };

    const stream = ctx.completion.run(request, completionDeps(ctx), {
      signal: runSignal,
      requestId,
      keyFingerprint,
    });

    try {
      for await (const event of stream) {
        switch (event.kind) {
          case "start": {
            model = event.model.length > 0 ? event.model : model;
            reasoningEnabled = event.reasoningEnabled;
            if (event.note !== undefined && event.note !== "") reasoningNote = event.note;
            if (event.variant !== undefined && event.variant !== "") reasoningEffort = event.variant;
            fallbackFrom = event.fallbackFrom;
            fallbackAttempts = event.fallbackAttempts;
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
                  // Kept at zero on purpose: usage is only known once the turn
                  // ends, and the authoritative numbers travel in `message_delta`.
                  // All four fields are present because the official SDK types
                  // them as non-optional on `message_start` too; this is
                  // documented in docs/API.md §4.
                  usage: {
                    input_tokens: 0,
                    output_tokens: 0,
                    cache_creation_input_tokens: 0,
                    cache_read_input_tokens: 0,
                  },
                  // Reported here as well as on the closing `message_delta`, so a
                  // streamed caller can detect an ignored generation knob without
                  // waiting for the turn to end (`docs/API.md`).
                  ...(unapplied.length > 0 ? { x_opencode: { unapplied } } : {}),
                },
              },
              "message_start",
            );
            break;
          }
          case "reasoning_delta": {
            sendReasoning(event.text);
            break;
          }
          case "reasoning_end": {
            // Step-scoped: a step ending does not end the turn, so the thinking
            // block stays open until another kind starts or the turn ends.
            // The provider may deliver the consolidated summary instead of (or
            // in addition to) deltas; adopt it only when it is longer, exactly
            // like `collectCompletion()` and the buffered route.
            if (event.text.length <= reasoningLength) break;
            const delta = event.text.slice(reasoningLength);
            sendReasoning(delta);
            break;
          }
          case "text_delta": {
            // Only assistant text is subject to `stop_sequences`; the filter
            // withholds a suffix that may still grow into a sequence.
            textLength += event.text.length;
            sendText(stopFilter.push(event.text));
            break;
          }
          case "text_end": {
            // Step-scoped: a step ending does not end the turn, so the text block
            // stays open until another kind starts or the turn ends.
            // A consolidated `text_end` is adopted only when it is longer than
            // what the deltas produced; only its unseen suffix is streamed.
            if (event.text.length <= textLength) break;
            const delta = event.text.slice(textLength);
            textLength = event.text.length;
            sendText(stopFilter.push(delta));
            break;
          }
          case "tool_calls": {
            // Every collected call is reported, exactly like the buffered route:
            // the stop sequence truncates the visible text only, so it must not
            // swallow a tool request the buffered body still carries (P-23).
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
            if (event.cost !== undefined) cost = event.cost;
            break;
          }
          case "error": {
            if (!opened) throw event.error;
            return failStream(event.error);
          }
          default:
            break;
        }
        // Throttle the producer when the client is not reading: `send()` never
        // blocks, so without this wait a slow reader would grow the write queue
        // without bound (bounded by the writer's drain timeout).
        await writer.drain();
      }
    } catch (error) {
      if (!opened) throw error;
      return failStream(toApiError(error, "OpenCode completion failed."));
    }

    // The upstream reported a failed turn (`finishReason: "error"`). The HTTP
    // status is already committed, so the failure travels as an `error` event
    // instead of a synthetic `end_turn` the caller would read as success.
    if (finishReason === "error") {
      return failStream(turnFailureError());
    }

    // A withheld suffix that never completed a stop sequence is still real text,
    // so it is flushed before the text block closes. A matched sequence is never
    // emitted. No text block is opened for a turn that produced none: the
    // buffered path contains no text block either.
    sendText(stopFilter.finish());
    closeOpen();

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
          stop_reason: stopReasonFor(stopFilter.matchedSequence, finishReason, calls, request.tools.length > 0),
          stop_sequence: stopFilter.matchedSequence ?? null,
        },
        usage: {
          // Anthropic counts thinking tokens inside `output_tokens`.
          output_tokens: usage.outputTokens + usage.reasoningTokens,
          input_tokens: usage.inputTokens,
          cache_read_input_tokens: usage.cacheReadTokens,
          cache_creation_input_tokens: usage.cacheWriteTokens,
        },
        // `cancelled` keeps `end_turn` but is flagged, so a client can tell an
        // interrupted answer from a complete one. The ignored generation knobs,
        // the provider cost and what happened to the thinking request travel on
        // the same closing frame, which is where a streamed Anthropic client can
        // read them.
        x_opencode: {
          ...(finishReason === "cancelled" ? { interrupted: true } : {}),
          ...(fallbackFrom === undefined ? {} : { fallback_from: fallbackFrom }),
          ...(fallbackAttempts === undefined ? {} : { fallback_attempts: fallbackAttempts }),
          reasoning: reasoningExtension(
            request.reasoning !== undefined && request.reasoning.disabled !== true,
            reasoningEnabled,
            reasoningEffort,
            reasoningNote,
          ),
          ...(request.stop !== undefined && request.stop.length > 0 ? { stop: [...request.stop] } : {}),
          ...(unapplied.length > 0 ? { unapplied } : {}),
          ...(cost !== undefined ? { cost } : {}),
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
        return await streamAnthropicMessage(
          reply,
          ctx,
          internal,
          abort.signal,
          request.id,
          requestKeyFingerprint(request),
        );
      }

      const collected = await ctx.completion.collect(internal, completionDeps(ctx), {
        signal: abort.signal,
        requestId: request.id,
        keyFingerprint: requestKeyFingerprint(request),
      });
      // The same filter the streaming path uses, so both paths truncate
      // identically. The upstream turn is not interrupted: `usage` still reports
      // every token it produced, including the text after the stop sequence.
      const truncated = truncateAtStopSequence(collected.text, internal.stop);
      return reply
        .status(200)
        .send(renderAnthropicMessage({ ...collected, text: truncated.text }, internal, truncated.stopSequence));
    } finally {
      abort.dispose();
    }
  });
}
