/**
 * OpenAI Responses API surface: `POST /v1/responses`.
 *
 * The Responses API is a superset of the chat-completions request shape: the
 * caller sends `instructions` plus a heterogeneous `input` list (messages,
 * function calls, function results, media parts), and receives either one
 * `response` object or a typed SSE event sequence (`response.created`,
 * `response.output_text.delta`, ...).
 *
 * Everything is normalised into the internal `InternalRequest` model and served
 * by `ctx.completion`, exactly like every other surface; this module only
 * translates wire formats.
 *
 * Not implemented, by design:
 *   - `previous_response_id` is accepted and ignored; the gateway has no
 *     server-side response store, so callers must resend the full `input`.
 *   - `store` is accepted and ignored; responses are never persisted. The value
 *     is echoed back as the caller sent it, so the field does not claim the
 *     response was stored.
 *   - `truncation` is accepted and echoed as given (default `"disabled"`) but
 *     never applied: the gateway does not trim history.
 *   - `reasoning` items in `input` are validated and ignored: a caller may
 *     resend a previous response's `output` verbatim, but provider-side thinking
 *     state cannot be replayed.
 *   - `include`, `service_tier`, `top_logprobs` and `user` are accepted for API
 *     compatibility and have no effect on the completion. `text.format` is not
 *     in this list: it is rendered into the prompt like the chat
 *     `response_format` (see "JSON output mode").
 */
import { randomUUID } from "node:crypto";
import type { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";
import { z } from "zod";
import { reasoningFromEffort } from "../common/reasoning.js";
import { normaliseArguments } from "../common/tools.js";
import { EMPTY_USAGE } from "../common/usage.js";
import { completionDeps, type AppContext } from "../../context.js";
import { ApiError, toApiError } from "../../errors.js";
import { createDisconnectSignal } from "../../http/disconnect.js";
import { SseWriter } from "../../http/sse.js";
import {
  createMediaBudget,
  formatOmissionNote,
  resolveAttachments,
  type MediaBudget,
  type MediaSource,
} from "../../media/resolve.js";
import type { ResolvedModel } from "../../upstream/models.js";
import type {
  CompletionEvent,
  FinishReason,
  InternalMessage,
  InternalRequest,
  NativeToolActivity,
  ResponseFormat,
  ToolCall,
  ToolDefinition,
  Usage,
} from "../../types/internal.js";

/** Metric label for this surface. */
const SURFACE = "openai.responses";

// --------------------------------------------------------------- validation ---

const mediaUrl = z.union([z.string(), z.object({ url: z.string() }).passthrough()]);

const inputTextPart = z.object({ type: z.literal("input_text"), text: z.string() }).passthrough();
const outputTextPart = z.object({ type: z.literal("output_text"), text: z.string() }).passthrough();
const summaryTextPart = z.object({ type: z.literal("summary_text"), text: z.string() }).passthrough();
const refusalPart = z.object({ type: z.literal("refusal"), refusal: z.string() }).passthrough();
const inputImagePart = z
  .object({ type: z.literal("input_image"), image_url: mediaUrl, detail: z.string().optional() })
  .passthrough();
const inputFilePart = z
  .object({
    type: z.literal("input_file"),
    filename: z.string().optional(),
    file_data: z.string().optional(),
    file_url: z.string().optional(),
    file_id: z.string().optional(),
  })
  .passthrough();
const inputAudioPart = z
  .object({
    type: z.literal("input_audio"),
    input_audio: z.object({ data: z.string(), format: z.string() }).passthrough(),
  })
  .passthrough();
const videoUrlPart = z
  .object({
    type: z.literal("video_url"),
    video_url: z.union([z.string(), z.object({ url: z.string() }).passthrough()]),
  })
  .passthrough();

const contentPart = z.union([
  inputTextPart,
  outputTextPart,
  summaryTextPart,
  refusalPart,
  inputImagePart,
  inputFilePart,
  inputAudioPart,
  videoUrlPart,
]);

const roleSchema = z.enum(["user", "assistant", "system", "developer"]);
const textContent = z.union([z.string(), z.array(contentPart)]);

const messageItemSchema = z
  .object({ type: z.literal("message").optional(), role: roleSchema, content: textContent })
  .passthrough();

const functionCallItemSchema = z
  .object({
    type: z.literal("function_call"),
    call_id: z.string(),
    name: z.string(),
    arguments: z.string().optional(),
  })
  .passthrough();

const functionCallOutputItem = z
  .object({
    type: z.literal("function_call_output"),
    call_id: z.string(),
    output: z.union([z.string(), z.array(contentPart)]).optional(),
  })
  .passthrough();

const itemReference = z.object({ type: z.literal("item_reference"), id: z.string() }).passthrough();

/**
 * One `summary`/`content` part of an echoed `reasoning` item.
 *
 * Only the shape matters: the item is validated and then ignored (see
 * `mapInputItems`), exactly like the Anthropic surface's `thinking` and
 * `redacted_thinking` blocks.
 */
const reasoningPart = z.object({ type: z.string(), text: z.string().optional() }).passthrough();

/**
 * A `reasoning` item echoed back from a previous response's `output`.
 *
 * The real Responses API accepts these in `input`, and this gateway's own
 * `output` contains them whenever reasoning was surfaced, so rejecting them
 * broke the documented pattern of resending a previous `output` as `input`.
 */
const reasoningInputItem = z
  .object({
    type: z.literal("reasoning"),
    id: z.string().optional(),
    summary: z.array(reasoningPart).optional(),
    content: z.array(reasoningPart).optional(),
    encrypted_content: z.string().nullable().optional(),
    status: z.string().optional(),
  })
  .passthrough();

const inputItem = z.union([
  functionCallItemSchema,
  functionCallOutputItem,
  itemReference,
  // Before `messageItemSchema`: a reasoning item has no `role`/`content`, so it
  // is recognised by its `type`, while the type-less message fallback in
  // `mapInputItems` stays last.
  reasoningInputItem,
  messageItemSchema,
]);

const reasoningOptions = z
  .object({
    effort: z.string().optional(),
    summary: z.enum(["auto", "concise", "detailed"]).optional(),
  })
  .passthrough();

const textFormat = z
  .object({
    type: z.enum(["text", "json_object", "json_schema"]),
    name: z.string().optional(),
    schema: z.record(z.string(), z.unknown()).optional(),
    strict: z.boolean().optional(),
  })
  .passthrough();

const responseTool = z
  .object({
    type: z.literal("function"),
    name: z.string(),
    description: z.string().optional(),
    parameters: z.record(z.string(), z.unknown()).optional(),
    strict: z.boolean().optional(),
  })
  .passthrough();

const toolChoice = z.union([
  z.string(),
  z
    .object({
      type: z.string().optional(),
      name: z.string().optional(),
      function: z.object({ name: z.string() }).passthrough().optional(),
    })
    .passthrough(),
]);

const responsesRequest = z
  .object({
    model: z.string(),
    input: z.union([z.string(), z.array(inputItem)]),
    instructions: z.string().optional(),
    stream: z.boolean().optional(),
    max_output_tokens: z.number().optional(),
    temperature: z.number().optional(),
    top_p: z.number().optional(),
    reasoning: reasoningOptions.optional(),
    tools: z.array(responseTool).optional(),
    tool_choice: toolChoice.optional(),
    text: z.object({ format: textFormat.optional() }).passthrough().optional(),
    metadata: z.record(z.string(), z.unknown()).optional(),
    user: z.string().optional(),
    previous_response_id: z.string().nullable().optional(),
    store: z.boolean().optional(),
    truncation: z.string().optional(),
    parallel_tool_calls: z.boolean().optional(),
    include: z.array(z.string()).optional(),
    service_tier: z.string().optional(),
    top_logprobs: z.number().optional(),
  })
  .strip();

type ResponsesRequest = z.infer<typeof responsesRequest>;
type InputItem = z.infer<typeof inputItem>;
type ContentPart = z.infer<typeof contentPart>;

/**
 * Optional top-level fields for which an explicit `null` means "unset".
 *
 * OpenAI SDKs serialise an untouched option as `null`, and OpenAI accepts that;
 * dropping the key before validation keeps zod (which rejects `null` for a
 * plain `.optional()`) from answering 400 for an omitted option. Required
 * fields (`model`, `input`) and the already-nullable `previous_response_id` are
 * deliberately absent from the set, as is per-item `messages[].content`.
 */
const NULL_MEANS_UNSET_FIELDS: ReadonlySet<string> = new Set([
  "instructions",
  "stream",
  "max_output_tokens",
  "temperature",
  "top_p",
  "reasoning",
  "tools",
  "tool_choice",
  "text",
  "metadata",
  "user",
  "store",
  "truncation",
  "parallel_tool_calls",
  "include",
  "service_tier",
  "top_logprobs",
]);

/** Drop top-level `null` values for the optional request fields above. */
function normaliseNullOptionals(body: unknown): unknown {
  if (typeof body !== "object" || body === null || Array.isArray(body)) return body;
  const record = body as Record<string, unknown>;
  const cleaned: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(record)) {
    if (value === null && NULL_MEANS_UNSET_FIELDS.has(key)) continue;
    cleaned[key] = value;
  }
  return cleaned;
}

// ------------------------------------------------------------- wire payloads ---

interface SummaryTextPart {
  type: "summary_text";
  text: string;
}

interface ReasoningTextPart {
  type: "reasoning_text";
  text: string;
}

interface ReasoningItem {
  id: string;
  type: "reasoning";
  summary: SummaryTextPart[];
  content: ReasoningTextPart[];
}

interface OutputTextPart {
  type: "output_text";
  text: string;
  annotations: unknown[];
}

interface MessageItem {
  id: string;
  type: "message";
  status: "in_progress" | "completed";
  role: "assistant";
  content: OutputTextPart[];
}

interface FunctionCallItem {
  id: string;
  type: "function_call";
  status: "in_progress" | "completed";
  call_id: string;
  name: string;
  arguments: string;
}

type ResponseOutputItem = ReasoningItem | MessageItem | FunctionCallItem;

interface ResponseUsage {
  input_tokens: number;
  output_tokens: number;
  total_tokens: number;
  input_tokens_details: { cached_tokens: number };
  output_tokens_details: { reasoning_tokens: number };
}

interface ResponseBody {
  id: string;
  object: "response";
  created_at: number;
  status: "in_progress" | "completed" | "incomplete" | "failed";
  model: string;
  output: ResponseOutputItem[];
  output_text: string;
  usage: ResponseUsage | null;
  parallel_tool_calls: boolean;
  tool_choice: string;
  tools: Array<Record<string, unknown>>;
  temperature: number | null;
  top_p: number | null;
  reasoning: { effort: string | null; summary: string | null };
  metadata: Record<string, unknown>;
  incomplete_details: { reason: string } | null;
  error: { code: string; message: string } | null;
  instructions: null;
  max_output_tokens: number | null;
  previous_response_id: null;
  store: boolean;
  truncation: string;
  x_opencode: {
    session_id: string;
    agent: string;
    variant: string | null;
    reused_session: boolean;
    native_tool_calls: NativeToolActivity[];
  };
}

/** Values echoed back to the caller, independent of what the upstream produced. */
interface ResponseEcho {
  model: string;
  tools: Array<Record<string, unknown>>;
  toolChoice: string;
  temperature: number | null;
  topP: number | null;
  maxOutputTokens: number | null;
  metadata: Record<string, unknown>;
  parallelToolCalls: boolean;
  truncation: string;
  store: boolean;
  reasoningEffort: string | null;
  reasoningSummary: string | null;
}

interface Prepared {
  request: InternalRequest;
  echo: ResponseEcho;
  /** True when the caller explicitly asked for reasoning output. */
  reasoningRequested: boolean;
}

/**
 * Failure reported when the upstream turn ended with `finishReason: "error"`.
 *
 * The orchestrator does not surface the upstream error object on the collected
 * result, so the terminal response carries this stable surrogate.
 */
const FAILED_TURN: { code: string; message: string } = {
  code: "upstream_error",
  message: "The upstream completion ended with an error.",
};

// ------------------------------------------------------------------ routing ---

export function registerOpenAiResponsesRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.post("/v1/responses", async (request: FastifyRequest, reply: FastifyReply) => {
    const parsed = responsesRequest.safeParse(normaliseNullOptionals(request.body ?? {}));
    if (!parsed.success) {
      const issue = parsed.error.issues[0];
      const param = issue !== undefined && issue.path.length > 0 ? issue.path.join(".") : undefined;
      throw ApiError.badRequest(issue?.message ?? "Invalid request body.", {
        code: "invalid_request",
        ...(param !== undefined ? { param } : {}),
      });
    }

    const body = parsed.data;
    // The signal exists before normalisation so media downloads started while
    // mapping the input can be cancelled when the caller disconnects.
    const abort = createDisconnectSignal(request, reply);

    try {
      // Resolve the model before opening a stream so an unknown model is
      // reported as an HTTP 404 rather than as an in-stream error event. The
      // orchestrator needs the canonical id plus any `#variant` suffix; the raw
      // caller string is never forwarded or echoed.
      const resolved = await ctx.models.resolve(body.model);
      const prepared = await prepare(body, resolved, request, ctx, abort.signal);

      if (body.stream === true) {
        await streamResponse(prepared, reply, ctx, abort.signal);
        return reply;
      }

      const collected = await ctx.completion.collect(prepared.request, completionDeps(ctx), {
        signal: abort.signal,
      });
      const output = buildOutput(collected.reasoning, collected.text, collected.calls);
      return reply.status(200).send(
        baseResponse(prepared, {
          id: newId("resp"),
          status: responseStatus(collected.finishReason),
          output,
          outputText: collected.text,
          usage: toResponseUsage(collected.usage),
          finishReason: collected.finishReason,
          sessionId: collected.sessionId,
          agent: collected.agent,
          variant: collected.variant ?? null,
          reusedSession: collected.reusedSession,
          nativeTools: collected.nativeTools,
          error: collected.finishReason === "error" ? FAILED_TURN : null,
        }),
      );
    } finally {
      abort.dispose();
    }
  });
}

// --------------------------------------------------------------- preparation ---

/**
 * Normalise one Responses request into an `InternalRequest`.
 *
 * `instructions` becomes a leading `system` message; media parts are resolved
 * through the shared media pipeline and attached to their user message.
 */
async function prepare(
  body: ResponsesRequest,
  resolved: ResolvedModel,
  request: FastifyRequest,
  ctx: AppContext,
  signal: AbortSignal,
): Promise<Prepared> {
  const messages: InternalMessage[] = [];
  if (body.instructions !== undefined && body.instructions.length > 0) {
    messages.push({ role: "system", text: body.instructions });
  }

  if (typeof body.input === "string") {
    messages.push({ role: "user", text: body.input });
  } else {
    // One budget for the whole request: the caps bound every input item together.
    const budget = createMediaBudget({
      maxCount: ctx.config.maxAttachments,
      maxBytes: ctx.config.maxAttachmentBytes,
    });
    messages.push(...(await mapInputItems(body.input, ctx, signal, budget)));
  }

  const tools: ToolDefinition[] = (body.tools ?? []).map((tool) => ({
    name: tool.name,
    parameters: tool.parameters ?? { type: "object", properties: {} },
    ...(tool.description !== undefined ? { description: tool.description } : {}),
  }));

  const choice = mapToolChoice(body.tool_choice);
  const reasoning = reasoningFromEffort(body.reasoning?.effort);
  const responseFormat = mapResponseFormat(body.text?.format);
  const conversationKey = headerValue(request, "x-conversation-id");
  const agent = headerValue(request, "x-opencode-agent");

  const internal: InternalRequest = {
    surface: "openai.responses",
    model: resolved.canonical,
    messages,
    stream: body.stream === true,
    tools,
    ...(resolved.variant !== undefined ? { variant: resolved.variant } : {}),
    ...(choice !== undefined ? { toolChoice: choice } : {}),
    ...(reasoning !== undefined ? { reasoning } : {}),
    ...(responseFormat !== undefined ? { responseFormat } : {}),
    ...(body.temperature !== undefined ? { temperature: body.temperature } : {}),
    ...(body.top_p !== undefined ? { topP: body.top_p } : {}),
    ...(body.max_output_tokens !== undefined ? { maxTokens: body.max_output_tokens } : {}),
    ...(body.parallel_tool_calls !== undefined ? { parallelToolCalls: body.parallel_tool_calls } : {}),
    ...(conversationKey !== undefined ? { conversationKey } : {}),
    ...(agent !== undefined ? { agent } : {}),
    ...(body.metadata !== undefined ? { metadata: body.metadata } : {}),
  };

  const echo: ResponseEcho = {
    model: resolved.canonical,
    tools: tools.map((tool) => ({
      type: "function",
      name: tool.name,
      description: tool.description ?? null,
      parameters: tool.parameters,
    })),
    toolChoice: echoToolChoice(body.tool_choice),
    temperature: body.temperature ?? null,
    topP: body.top_p ?? null,
    maxOutputTokens: body.max_output_tokens ?? null,
    metadata: body.metadata ?? {},
    parallelToolCalls: body.parallel_tool_calls !== false,
    truncation: body.truncation ?? "disabled",
    store: body.store === true,
    reasoningEffort: reasoning?.effort ?? null,
    reasoningSummary: body.reasoning?.summary ?? null,
  };

  return { request: internal, echo, reasoningRequested: reasoning?.enabled === true };
}

/** Map the `input` array onto internal messages, preserving order. */
async function mapInputItems(
  items: InputItem[],
  ctx: AppContext,
  signal: AbortSignal,
  budget: MediaBudget,
): Promise<InternalMessage[]> {
  const messages: InternalMessage[] = [];

  for (const item of items) {
    if (item.type === "function_call") {
      const call: ToolCall = {
        id: item.call_id,
        name: item.name,
        arguments: normaliseArguments(item.arguments ?? "{}"),
      };
      messages.push({ role: "assistant", text: "", toolCalls: [call] });
      continue;
    }
    if (item.type === "function_call_output") {
      messages.push({ role: "tool", text: contentToText(item.output), toolCallId: item.call_id });
      continue;
    }
    if (item.type === "item_reference") {
      // References point at stored responses, which this gateway does not keep.
      continue;
    }
    if (item.type === "reasoning") {
      // Accepted for multi-turn replay compatibility and ignored: a `reasoning`
      // item carries provider-side thinking state the gateway cannot store (the
      // Anthropic surface does the same for `thinking`/`redacted_thinking`).
      // Folding the text into the prompt would change token accounting and the
      // sticky-session prefix hash.
      continue;
    }
    // `type` is optional on message items, so discriminate structurally here.
    if (typeof item.role !== "string" || item.content === undefined) continue;
    messages.push(await mapMessageItem(item.role, item.content, ctx, signal, budget));
  }

  return messages;
}

/** Map one message-typed input item, resolving any media parts to attachments. */
async function mapMessageItem(
  role: "user" | "assistant" | "system" | "developer",
  content: string | ContentPart[],
  ctx: AppContext,
  signal: AbortSignal,
  budget: MediaBudget,
): Promise<InternalMessage> {
  if (typeof content === "string") return { role, text: content };

  const text: string[] = [];
  const media: MediaSource[] = [];
  for (const part of content) {
    switch (part.type) {
      case "input_text":
      case "output_text":
      case "summary_text":
        text.push(part.text);
        break;
      case "refusal":
        text.push(part.refusal);
        break;
      case "input_image":
        media.push(urlSource(urlOf(part.image_url)));
        break;
      case "input_file": {
        if (part.file_id !== undefined && part.file_data === undefined && part.file_url === undefined) {
          throw ApiError.badRequest(
            "`file_id` references are not supported: send `file_data` as base64/a data URI or a `file_url`.",
            { code: "unsupported_file_reference", param: "input" },
          );
        }
        const source: MediaSource = {};
        if (part.file_data !== undefined) {
          if (isDataUri(part.file_data)) source.dataUri = part.file_data;
          else source.base64 = part.file_data;
        }
        if (part.file_url !== undefined) source.url = part.file_url;
        if (part.filename !== undefined) source.name = part.filename;
        media.push(source);
        break;
      }
      case "input_audio": {
        const format = part.input_audio.format;
        const source: MediaSource = { mime: format.includes("/") ? format : `audio/${format.toLowerCase()}` };
        if (isDataUri(part.input_audio.data)) source.dataUri = part.input_audio.data;
        else source.base64 = part.input_audio.data;
        media.push(source);
        break;
      }
      case "video_url":
        media.push(urlSource(urlOf(part.video_url)));
        break;
      default:
        break;
    }
  }

  const message: InternalMessage = { role, text: text.join("\n") };
  if (media.length > 0) {
    // One request-level budget, so the attachment caps bound the work of every
    // item together: sources beyond it are reported in the text instead of fetched.
    const { attachments, omitted } = await resolveAttachments(media, ctx.config, {
      signal,
      budget,
      field: "input",
    });
    if (attachments.length > 0) message.attachments = attachments;
    const note = formatOmissionNote(omitted, {
      maxCount: ctx.config.maxAttachments,
      maxBytes: ctx.config.maxAttachmentBytes,
    });
    if (note.length > 0) message.text = [message.text, note].filter((part) => part.length > 0).join("\n");
  }
  return message;
}

function urlOf(value: string | { url: string }): string {
  return typeof value === "string" ? value : value.url;
}

function isDataUri(value: string): boolean {
  return value.startsWith("data:");
}

/**
 * Build a media source from a URL-ish field.
 *
 * `resolveAttachment` keeps `dataUri` and `url` mutually exclusive, and treats
 * `url` as http(s)-only, so inline data URIs must not be routed through `url`.
 */
function urlSource(value: string): MediaSource {
  return isDataUri(value) ? { dataUri: value } : { url: value };
}

/** Flatten text-ish content; used for `function_call_output`. */
function contentToText(value: string | ContentPart[] | undefined): string {
  if (value === undefined) return "";
  if (typeof value === "string") return value;
  return value
    .map((part) => {
      switch (part.type) {
        case "input_text":
        case "output_text":
        case "summary_text":
          return part.text;
        case "refusal":
          return part.refusal;
        default:
          return "";
      }
    })
    .filter((entry) => entry.length > 0)
    .join("\n");
}

/** Map the Responses `text.format` object onto the internal JSON output request. */
function mapResponseFormat(format: z.infer<typeof textFormat> | undefined): ResponseFormat | undefined {
  if (format === undefined || format.type === "text") return undefined;
  if (format.type === "json_object") return { type: "json_object" };
  return {
    type: "json_schema",
    ...(format.name !== undefined ? { name: format.name } : {}),
    ...(format.schema !== undefined ? { schema: format.schema } : {}),
  };
}

function mapToolChoice(value: unknown): InternalRequest["toolChoice"] | undefined {
  if (typeof value === "string") {
    if (value === "auto" || value === "none" || value === "required") return value;
    return undefined;
  }
  if (typeof value !== "object" || value === null) return undefined;
  const record = value as { name?: unknown; function?: { name?: unknown } };
  const name = typeof record.name === "string" ? record.name : record.function?.name;
  return typeof name === "string" && name.length > 0 ? { name } : undefined;
}

/** Render `tool_choice` back into the vocabulary of the Responses API. */
function echoToolChoice(value: unknown): string {
  if (typeof value === "string") return value;
  const choice = mapToolChoice(value);
  if (choice === undefined) return "auto";
  if (typeof choice === "string") return choice;
  return `function:${choice.name}`;
}

function headerValue(request: FastifyRequest, name: string): string | undefined {
  const raw = request.headers[name];
  if (typeof raw === "string" && raw.length > 0) return raw;
  const first = Array.isArray(raw) ? raw[0] : undefined;
  return first !== undefined && first.length > 0 ? first : undefined;
}

// ------------------------------------------------------------------ payload ---

function newId(prefix: string): string {
  return `${prefix}_${randomUUID().replace(/-/g, "")}`;
}

function toResponseUsage(usage: Usage): ResponseUsage {
  // Reasoning tokens are a subset of the output tokens on the OpenAI wire
  // format, so `output_tokens` folds them in while
  // `output_tokens_details.reasoning_tokens` keeps exposing the subset. That
  // makes `input_tokens + output_tokens === total_tokens` for every turn.
  const outputTokens = usage.outputTokens + usage.reasoningTokens;
  return {
    input_tokens: usage.inputTokens,
    output_tokens: outputTokens,
    total_tokens: usage.inputTokens + outputTokens,
    input_tokens_details: { cached_tokens: usage.cacheReadTokens },
    output_tokens_details: { reasoning_tokens: usage.reasoningTokens },
  };
}

function reasoningItem(id: string, text: string): ReasoningItem {
  const summary: SummaryTextPart[] = text.length > 0 ? [{ type: "summary_text", text }] : [];
  const content: ReasoningTextPart[] = text.length > 0 ? [{ type: "reasoning_text", text }] : [];
  return { id, type: "reasoning", summary, content };
}

function messageItem(id: string, text: string, status: MessageItem["status"]): MessageItem {
  return {
    id,
    type: "message",
    status,
    role: "assistant",
    content: status === "completed" ? [{ type: "output_text", text, annotations: [] }] : [],
  };
}

function functionCallItem(call: ToolCall, status: FunctionCallItem["status"]): FunctionCallItem {
  return {
    id: newId("fc"),
    type: "function_call",
    status,
    call_id: call.id,
    name: call.name,
    arguments: call.arguments,
  };
}

/** Assemble the final `output` array: reasoning, message, then function calls. */
function buildOutput(reasoning: string, text: string, calls: ToolCall[]): ResponseOutputItem[] {
  const output: ResponseOutputItem[] = [];
  if (reasoning.length > 0) output.push(reasoningItem(newId("rs"), reasoning));
  if (text.length > 0) output.push(messageItem(newId("msg"), text, "completed"));
  for (const call of calls) output.push(functionCallItem(call, "completed"));
  return output;
}

interface ResponseState {
  id: string;
  status: ResponseBody["status"];
  output: ResponseOutputItem[];
  outputText: string;
  usage: ResponseUsage | null;
  finishReason?: FinishReason;
  sessionId: string;
  agent: string;
  variant: string | null;
  reusedSession: boolean;
  nativeTools: NativeToolActivity[];
  /** Populated only for a `failed` response. */
  error?: { code: string; message: string } | null;
}

/** Wire status for a finished turn; only `length`/`error` override `completed`. */
function responseStatus(finishReason: FinishReason): ResponseBody["status"] {
  if (finishReason === "error") return "failed";
  if (finishReason === "length") return "incomplete";
  return "completed";
}

function baseResponse(prepared: Prepared, state: ResponseState): ResponseBody {
  const inProgress = state.status === "in_progress";
  const failed = state.status === "failed";
  const incomplete = !inProgress && !failed && state.finishReason === "length";
  const status: ResponseBody["status"] = inProgress
    ? "in_progress"
    : failed
      ? "failed"
      : incomplete
        ? "incomplete"
        : "completed";

  return {
    id: state.id,
    object: "response",
    created_at: Math.floor(Date.now() / 1000),
    status,
    model: prepared.echo.model,
    output: state.output,
    output_text: state.outputText,
    usage: state.usage,
    parallel_tool_calls: prepared.echo.parallelToolCalls,
    tool_choice: prepared.echo.toolChoice,
    tools: prepared.echo.tools,
    temperature: prepared.echo.temperature,
    top_p: prepared.echo.topP,
    reasoning: { effort: prepared.echo.reasoningEffort, summary: prepared.echo.reasoningSummary },
    metadata: prepared.echo.metadata,
    incomplete_details: incomplete ? { reason: "max_output_tokens" } : null,
    error: state.error ?? null,
    instructions: null,
    max_output_tokens: prepared.echo.maxOutputTokens,
    previous_response_id: null,
    store: prepared.echo.store,
    truncation: prepared.echo.truncation,
    x_opencode: {
      session_id: state.sessionId,
      agent: state.agent,
      variant: state.variant,
      reused_session: state.reusedSession,
      native_tool_calls: state.nativeTools,
    },
  };
}

// ---------------------------------------------------------------- streaming ---

interface StreamState {
  id: string;
  sessionId: string;
  agent: string;
  variant: string | null;
  reusedSession: boolean;
  nativeTools: NativeToolActivity[];
  reasoningEnabled: boolean;
  reasoningRequested: boolean;
  reasoningId: string;
  reasoningStarted: boolean;
  reasoningVisible: boolean;
  reasoningText: string;
  messageId: string;
  messageStarted: boolean;
  text: string;
  calls: ToolCall[];
  usage: Usage | null;
  finishReason: FinishReason;
  /**
   * Next `sequence_number` to emit. It lives on the state (rather than in a
   * local of `pipeEvents`) so a failure raised after the loop — in
   * `finaliseStream`, or by the outer catch — still emits the next contiguous
   * value instead of restarting or jumping.
   */
  sequence: number;
  /**
   * Send the SSE head on first use. Opening lazily keeps the status line
   * unsent until the first event (or the first failure) is known, so a
   * pre-stream error is still reported as a real HTTP status.
   */
  ensureOpen: () => void;
}

async function streamResponse(
  prepared: Prepared,
  reply: FastifyReply,
  ctx: AppContext,
  signal: AbortSignal,
): Promise<void> {
  const writer = new SseWriter(reply);
  ctx.metrics.activeStreams.inc({ surface: SURFACE });
  let opened = false;
  const ensureOpen = (): void => {
    if (opened) return;
    writer.open();
    opened = true;
  };
  const state: StreamState = {
    id: newId("resp"),
    sessionId: "",
    agent: prepared.request.agent ?? "",
    variant: null,
    reusedSession: false,
    nativeTools: [],
    reasoningEnabled: false,
    reasoningRequested: prepared.reasoningRequested,
    reasoningId: newId("rs"),
    reasoningStarted: false,
    reasoningVisible: false,
    reasoningText: "",
    messageId: newId("msg"),
    messageStarted: false,
    text: "",
    calls: [],
    usage: null,
    finishReason: "stop",
    sequence: 0,
    ensureOpen,
  };

  try {
    const events = ctx.completion.run(prepared.request, completionDeps(ctx), { signal });
    await pipeEvents(events, writer, prepared, state);
  } catch (error) {
    // A head that could not be written still has a status line to send, so the
    // failure is rethrown for Fastify; only a started stream reports in-band.
    if (!opened) throw error;
    sendFailure(writer, prepared, state, toApiError(error, "OpenCode completion failed."));
  } finally {
    ctx.metrics.activeStreams.dec({ surface: SURFACE });
    if (opened) writer.close();
  }
}

function errorFrame(
  error: { code: string; message: string; param?: string; retryAfterMs?: number },
  sequence: number,
): Record<string, unknown> {
  return {
    type: "error",
    code: error.code,
    message: error.message,
    param: error.param ?? null,
    sequence_number: sequence,
    // The HTTP status is already committed once streaming starts, so a
    // rate-limit hint is carried here instead of in a `retry-after` header.
    ...(error.retryAfterMs !== undefined && error.retryAfterMs > 0 ? { retry_after_ms: error.retryAfterMs } : {}),
  };
}

/**
 * Write one frame, advancing the shared counter only once it has been emitted.
 *
 * A payload that cannot be serialised never reaches the wire, so it must not
 * consume a `sequence_number`; doing so would leave a hole in the stream.
 */
function emitFrame(
  writer: SseWriter,
  state: StreamState,
  event: string,
  build: (sequence: number) => Record<string, unknown>,
): void {
  const sequence = state.sequence;
  state.ensureOpen();
  writer.send(build(sequence), event);
  state.sequence = sequence + 1;
}

/** Terminal response object for a stream that failed after its first frames. */
function failedStreamResponse(
  prepared: Prepared,
  state: StreamState,
  error: { code: string; message: string },
): ResponseBody {
  const output: ResponseOutputItem[] = [];
  if (state.reasoningVisible && state.reasoningText.length > 0) {
    output.push(reasoningItem(state.reasoningId, state.reasoningText));
  }
  if (state.messageStarted || state.text.length > 0) {
    output.push(messageItem(state.messageId, state.text, "completed"));
  }
  for (const call of state.calls) output.push(functionCallItem(call, "completed"));

  return baseResponse(prepared, {
    id: state.id,
    status: "failed",
    output,
    outputText: state.text,
    usage: toResponseUsage(state.usage ?? EMPTY_USAGE),
    finishReason: state.finishReason,
    sessionId: state.sessionId,
    agent: state.agent,
    variant: state.variant,
    reusedSession: state.reusedSession,
    nativeTools: state.nativeTools,
    error,
  });
}

/**
 * Emit the legacy flat `event: error` frame followed by the spec-shaped
 * terminal `response.failed` event, both consuming the live counter.
 */
function sendFailure(writer: SseWriter, prepared: Prepared, state: StreamState, error: ApiError): void {
  emitFrame(writer, state, "error", (sequence) => errorFrame(error, sequence));
  emitFrame(writer, state, "response.failed", (sequence) => ({
    type: "response.failed",
    sequence_number: sequence,
    response: failedStreamResponse(prepared, state, { code: error.code, message: error.message }),
  }));
}

async function pipeEvents(
  events: AsyncGenerator<CompletionEvent>,
  writer: SseWriter,
  prepared: Prepared,
  state: StreamState,
): Promise<void> {
  const inProgress = (): ResponseBody =>
    baseResponse(prepared, {
      id: state.id,
      status: "in_progress",
      output: [],
      outputText: "",
      usage: null,
      sessionId: state.sessionId,
      agent: state.agent,
      variant: state.variant,
      reusedSession: state.reusedSession,
      nativeTools: state.nativeTools,
      error: null,
    });

  // Pull the first event before committing the head. A failure raised while the
  // orchestrator prepares the turn (event stream unavailable, upstream refusal)
  // reaches the adapter as a **yielded** `kind: "error"` event, so it must be
  // inspected here: emitting the frames below would commit a 200 SSE head and
  // report a pre-flight failure as an in-band `response.failed`.
  const iterator = events[Symbol.asyncIterator]();
  const first = await iterator.next();
  if (!first.done && first.value.kind === "error") throw first.value.error;

  emitFrame(writer, state, "response.created", (sequence) => ({
    type: "response.created",
    sequence_number: sequence,
    response: inProgress(),
  }));
  emitFrame(writer, state, "response.in_progress", (sequence) => ({
    type: "response.in_progress",
    sequence_number: sequence,
    response: inProgress(),
  }));

  try {
    for (let result = first; !result.done; result = await iterator.next()) {
      const event = result.value;
      switch (event.kind) {
        case "start":
          state.sessionId = event.sessionId;
          state.agent = event.agent ?? state.agent;
          state.variant = event.variant ?? null;
          state.reusedSession = event.reusedSession;
          state.reasoningEnabled = event.reasoningEnabled;
          break;

        case "reasoning_delta": {
          if (!state.reasoningEnabled && !state.reasoningRequested) break;
          state.reasoningVisible = true;
          if (!state.reasoningStarted) {
            state.reasoningStarted = true;
            emitFrame(writer, state, "response.reasoning_summary_part.added", (sequence) => ({
              type: "response.reasoning_summary_part.added",
              sequence_number: sequence,
              item_id: state.reasoningId,
              output_index: reasoningOutputIndex(),
              summary_index: 0,
              part: { type: "summary_text", text: "" },
            }));
          }
          state.reasoningText += event.text;
          emitFrame(writer, state, "response.reasoning_summary_text.delta", (sequence) => ({
            type: "response.reasoning_summary_text.delta",
            sequence_number: sequence,
            item_id: state.reasoningId,
            output_index: reasoningOutputIndex(),
            summary_index: 0,
            delta: event.text,
          }));
          break;
        }

        case "reasoning_end": {
          if (event.text.length > 0) state.reasoningText = event.text;
          if (!state.reasoningStarted) {
            // The provider sent the consolidated summary without deltas.
            if (!state.reasoningEnabled && !state.reasoningRequested) break;
            if (state.reasoningText.length === 0) break;
            state.reasoningStarted = true;
            state.reasoningVisible = true;
            emitFrame(writer, state, "response.reasoning_summary_part.added", (sequence) => ({
              type: "response.reasoning_summary_part.added",
              sequence_number: sequence,
              item_id: state.reasoningId,
              output_index: reasoningOutputIndex(),
              summary_index: 0,
              part: { type: "summary_text", text: "" },
            }));
          }
          if (!state.reasoningVisible) break;
          emitFrame(writer, state, "response.reasoning_summary_text.done", (sequence) => ({
            type: "response.reasoning_summary_text.done",
            sequence_number: sequence,
            item_id: state.reasoningId,
            output_index: reasoningOutputIndex(),
            summary_index: 0,
            text: state.reasoningText,
          }));
          emitFrame(writer, state, "response.reasoning_summary_part.done", (sequence) => ({
            type: "response.reasoning_summary_part.done",
            sequence_number: sequence,
            item_id: state.reasoningId,
            output_index: reasoningOutputIndex(),
            summary_index: 0,
            part: { type: "summary_text", text: state.reasoningText },
          }));
          break;
        }

        case "text_delta": {
          if (!state.messageStarted) {
            state.messageStarted = true;
            emitFrame(writer, state, "response.output_item.added", (sequence) => ({
              type: "response.output_item.added",
              sequence_number: sequence,
              output_index: messageOutputIndex(state),
              item: messageItem(state.messageId, "", "in_progress"),
            }));
            emitFrame(writer, state, "response.content_part.added", (sequence) => ({
              type: "response.content_part.added",
              sequence_number: sequence,
              item_id: state.messageId,
              output_index: messageOutputIndex(state),
              content_index: 0,
              part: { type: "output_text", text: "", annotations: [] },
            }));
          }
          state.text += event.text;
          emitFrame(writer, state, "response.output_text.delta", (sequence) => ({
            type: "response.output_text.delta",
            sequence_number: sequence,
            item_id: state.messageId,
            output_index: messageOutputIndex(state),
            content_index: 0,
            delta: event.text,
          }));
          break;
        }

        case "text_end":
          if (event.text.length > state.text.length) state.text = event.text;
          break;

        case "tool_calls":
          state.calls.push(...event.calls);
          break;

        case "native_tool":
          state.nativeTools.push(event.activity);
          break;

        case "usage":
          state.usage = event.usage;
          break;

        case "end":
          state.finishReason = event.finishReason;
          state.usage = event.usage;
          break;

        case "error":
          sendFailure(writer, prepared, state, event.error);
          return;

        default:
          break;
      }
    }
  } catch (error) {
    sendFailure(writer, prepared, state, toApiError(error, "OpenCode completion failed."));
    return;
  }

  finaliseStream(writer, prepared, state);
}

/** Emit the closing frames plus `response.completed` / `response.incomplete` / `response.failed`. */
function finaliseStream(writer: SseWriter, prepared: Prepared, state: StreamState): void {
  let outputIndex = 0;
  // Items already announced through `response.output_item.done`; the closing
  // `response.completed` payload must reuse these exact ids and shapes, not
  // regenerate them, or clients cannot correlate the stream with the result.
  const doneItems: ResponseOutputItem[] = [];

  if (state.reasoningVisible) {
    const item = reasoningItem(state.reasoningId, state.reasoningText);
    emitFrame(writer, state, "response.output_item.done", (sequence) => ({
      type: "response.output_item.done",
      sequence_number: sequence,
      output_index: outputIndex,
      item,
    }));
    doneItems.push(item);
    outputIndex += 1;
  }

  if (state.messageStarted) {
    emitFrame(writer, state, "response.output_text.done", (sequence) => ({
      type: "response.output_text.done",
      sequence_number: sequence,
      item_id: state.messageId,
      output_index: outputIndex,
      content_index: 0,
      text: state.text,
    }));
    emitFrame(writer, state, "response.content_part.done", (sequence) => ({
      type: "response.content_part.done",
      sequence_number: sequence,
      item_id: state.messageId,
      output_index: outputIndex,
      content_index: 0,
      part: { type: "output_text", text: state.text, annotations: [] },
    }));
    const item = messageItem(state.messageId, state.text, "completed");
    emitFrame(writer, state, "response.output_item.done", (sequence) => ({
      type: "response.output_item.done",
      sequence_number: sequence,
      output_index: outputIndex,
      item,
    }));
    doneItems.push(item);
    outputIndex += 1;
  }

  for (const call of state.calls) {
    const item = functionCallItem(call, "in_progress");
    emitFrame(writer, state, "response.output_item.added", (sequence) => ({
      type: "response.output_item.added",
      sequence_number: sequence,
      output_index: outputIndex,
      item,
    }));
    emitFrame(writer, state, "response.function_call_arguments.delta", (sequence) => ({
      type: "response.function_call_arguments.delta",
      sequence_number: sequence,
      item_id: item.id,
      output_index: outputIndex,
      delta: call.arguments,
    }));
    emitFrame(writer, state, "response.function_call_arguments.done", (sequence) => ({
      type: "response.function_call_arguments.done",
      sequence_number: sequence,
      item_id: item.id,
      output_index: outputIndex,
      arguments: call.arguments,
    }));
    const completedItem = { ...item, status: "completed" } as ResponseOutputItem;
    emitFrame(writer, state, "response.output_item.done", (sequence) => ({
      type: "response.output_item.done",
      sequence_number: sequence,
      output_index: outputIndex,
      item: completedItem,
    }));
    doneItems.push(completedItem);
    outputIndex += 1;
  }

  const incomplete = state.finishReason === "length";
  const failed = state.finishReason === "error";
  const output: ResponseOutputItem[] = doneItems;

  const final = baseResponse(prepared, {
    id: state.id,
    status: failed ? "failed" : incomplete ? "incomplete" : "completed",
    output,
    outputText: state.text,
    usage: toResponseUsage(state.usage ?? EMPTY_USAGE),
    finishReason: state.finishReason,
    sessionId: state.sessionId,
    agent: state.agent,
    variant: state.variant,
    reusedSession: state.reusedSession,
    nativeTools: state.nativeTools,
    error: failed ? FAILED_TURN : null,
  });

  if (failed) {
    // The flat error frame is kept for clients written against the previous
    // behaviour; `response.failed` below is the spec-shaped terminal event.
    emitFrame(writer, state, "error", (sequence) => errorFrame(FAILED_TURN, sequence));
  }

  const type = failed ? "response.failed" : incomplete ? "response.incomplete" : "response.completed";
  emitFrame(writer, state, type, (sequence) => ({ type, sequence_number: sequence, response: final }));
}

/** Reasoning always occupies output index 0 when it is visible. */
function reasoningOutputIndex(): number {
  return 0;
}

/** The message follows the reasoning item when one was emitted. */
function messageOutputIndex(state: StreamState): number {
  return state.reasoningVisible ? 1 : 0;
}
