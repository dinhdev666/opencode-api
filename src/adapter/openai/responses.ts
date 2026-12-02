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
 *   - `store` is accepted and ignored; responses are never persisted, and the
 *     echoed response always reports `store: false`.
 *   - `include`, `service_tier`, `top_logprobs`, `user` and `text.format` are
 *     accepted for API compatibility and have no effect on the completion.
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
import { resolveAttachment, type MediaSource } from "../../media/resolve.js";
import type {
  Attachment,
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

const inputItem = z.union([functionCallItemSchema, functionCallOutputItem, itemReference, messageItemSchema]);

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
  status: "in_progress" | "completed" | "incomplete";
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
  error: null;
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

// ------------------------------------------------------------------ routing ---

export function registerOpenAiResponsesRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.post("/v1/responses", async (request: FastifyRequest, reply: FastifyReply) => {
    const parsed = responsesRequest.safeParse(request.body ?? {});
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
      // reported as an HTTP 404 rather than as an in-stream error event.
      await ctx.models.resolve(body.model);
      const prepared = await prepare(body, request, ctx, abort.signal);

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
          status: collected.finishReason === "length" ? "incomplete" : "completed",
          output,
          outputText: collected.text,
          usage: toResponseUsage(collected.usage),
          finishReason: collected.finishReason,
          sessionId: collected.sessionId,
          agent: collected.agent,
          variant: collected.variant ?? null,
          reusedSession: collected.reusedSession,
          nativeTools: collected.nativeTools,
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
    messages.push(...(await mapInputItems(body.input, ctx, signal)));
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
    model: body.model,
    messages,
    stream: body.stream === true,
    tools,
    ...(choice !== undefined ? { toolChoice: choice } : {}),
    ...(reasoning !== undefined ? { reasoning } : {}),
    ...(responseFormat !== undefined ? { responseFormat } : {}),
    ...(body.temperature !== undefined ? { temperature: body.temperature } : {}),
    ...(body.top_p !== undefined ? { topP: body.top_p } : {}),
    ...(body.max_output_tokens !== undefined ? { maxTokens: body.max_output_tokens } : {}),
    ...(conversationKey !== undefined ? { conversationKey } : {}),
    ...(agent !== undefined ? { agent } : {}),
    ...(body.metadata !== undefined ? { metadata: body.metadata } : {}),
  };

  const echo: ResponseEcho = {
    model: body.model,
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
async function mapInputItems(items: InputItem[], ctx: AppContext, signal: AbortSignal): Promise<InternalMessage[]> {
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
    // `type` is optional on message items, so discriminate structurally here.
    if (typeof item.role !== "string" || item.content === undefined) continue;
    messages.push(await mapMessageItem(item.role, item.content, ctx, signal));
  }

  return messages;
}

/** Map one message-typed input item, resolving any media parts to attachments. */
async function mapMessageItem(
  role: "user" | "assistant" | "system" | "developer",
  content: string | ContentPart[],
  ctx: AppContext,
  signal: AbortSignal,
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
    const attachments: Attachment[] = [];
    for (const source of media) {
      attachments.push(await resolveAttachment(source, ctx.config, { signal }));
    }
    message.attachments = attachments;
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
  return {
    input_tokens: usage.inputTokens,
    output_tokens: usage.outputTokens,
    total_tokens: usage.totalTokens,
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
}

function baseResponse(prepared: Prepared, state: ResponseState): ResponseBody {
  const inProgress = state.status === "in_progress";
  const incomplete = !inProgress && state.finishReason === "length";

  return {
    id: state.id,
    object: "response",
    created_at: Math.floor(Date.now() / 1000),
    status: inProgress ? "in_progress" : incomplete ? "incomplete" : "completed",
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
    error: null,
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

  try {
    writer.open();
    opened = true;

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
    };

    const events = ctx.completion.run(prepared.request, completionDeps(ctx), { signal });
    await pipeEvents(events, writer, prepared, state);
  } catch (error) {
    // A head that could not be written still has a status line to send, so the
    // failure is rethrown for Fastify; only a started stream reports in-band.
    if (!opened) throw error;
    const apiError = toApiError(error, "OpenCode completion failed.");
    writer.send(errorFrame(apiError, Number.MAX_SAFE_INTEGER), "error");
  } finally {
    ctx.metrics.activeStreams.dec({ surface: SURFACE });
    if (opened) writer.close();
  }
}

function errorFrame(error: ApiError, sequence: number): Record<string, unknown> {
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

async function pipeEvents(
  events: AsyncGenerator<CompletionEvent>,
  writer: SseWriter,
  prepared: Prepared,
  state: StreamState,
): Promise<void> {
  let sequence = 0;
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
    });

  writer.send({ type: "response.created", sequence_number: sequence++, response: inProgress() }, "response.created");
  writer.send(
    { type: "response.in_progress", sequence_number: sequence++, response: inProgress() },
    "response.in_progress",
  );

  try {
    for await (const event of events) {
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
            writer.send(
              {
                type: "response.reasoning_summary_part.added",
                sequence_number: sequence++,
                item_id: state.reasoningId,
                output_index: reasoningOutputIndex(),
                summary_index: 0,
                part: { type: "summary_text", text: "" },
              },
              "response.reasoning_summary_part.added",
            );
          }
          state.reasoningText += event.text;
          writer.send(
            {
              type: "response.reasoning_summary_text.delta",
              sequence_number: sequence++,
              item_id: state.reasoningId,
              output_index: reasoningOutputIndex(),
              summary_index: 0,
              delta: event.text,
            },
            "response.reasoning_summary_text.delta",
          );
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
            writer.send(
              {
                type: "response.reasoning_summary_part.added",
                sequence_number: sequence++,
                item_id: state.reasoningId,
                output_index: reasoningOutputIndex(),
                summary_index: 0,
                part: { type: "summary_text", text: "" },
              },
              "response.reasoning_summary_part.added",
            );
          }
          if (!state.reasoningVisible) break;
          writer.send(
            {
              type: "response.reasoning_summary_text.done",
              sequence_number: sequence++,
              item_id: state.reasoningId,
              output_index: reasoningOutputIndex(),
              summary_index: 0,
              text: state.reasoningText,
            },
            "response.reasoning_summary_text.done",
          );
          writer.send(
            {
              type: "response.reasoning_summary_part.done",
              sequence_number: sequence++,
              item_id: state.reasoningId,
              output_index: reasoningOutputIndex(),
              summary_index: 0,
              part: { type: "summary_text", text: state.reasoningText },
            },
            "response.reasoning_summary_part.done",
          );
          break;
        }

        case "text_delta": {
          if (!state.messageStarted) {
            state.messageStarted = true;
            writer.send(
              {
                type: "response.output_item.added",
                sequence_number: sequence++,
                output_index: messageOutputIndex(state),
                item: messageItem(state.messageId, "", "in_progress"),
              },
              "response.output_item.added",
            );
            writer.send(
              {
                type: "response.content_part.added",
                sequence_number: sequence++,
                item_id: state.messageId,
                output_index: messageOutputIndex(state),
                content_index: 0,
                part: { type: "output_text", text: "", annotations: [] },
              },
              "response.content_part.added",
            );
          }
          state.text += event.text;
          writer.send(
            {
              type: "response.output_text.delta",
              sequence_number: sequence++,
              item_id: state.messageId,
              output_index: messageOutputIndex(state),
              content_index: 0,
              delta: event.text,
            },
            "response.output_text.delta",
          );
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
          writer.send(errorFrame(event.error, sequence++), "error");
          return;

        default:
          break;
      }
    }
  } catch (error) {
    writer.send(errorFrame(toApiError(error, "OpenCode completion failed."), sequence++), "error");
    return;
  }

  finaliseStream(writer, prepared, state, sequence);
}

/** Emit the closing frames plus `response.completed` / `response.incomplete`. */
function finaliseStream(writer: SseWriter, prepared: Prepared, state: StreamState, startSequence: number): void {
  let sequence = startSequence;
  let outputIndex = 0;
  // Items already announced through `response.output_item.done`; the closing
  // `response.completed` payload must reuse these exact ids and shapes, not
  // regenerate them, or clients cannot correlate the stream with the result.
  const doneItems: ResponseOutputItem[] = [];

  if (state.reasoningVisible) {
    const item = reasoningItem(state.reasoningId, state.reasoningText);
    writer.send(
      {
        type: "response.output_item.done",
        sequence_number: sequence++,
        output_index: outputIndex,
        item,
      },
      "response.output_item.done",
    );
    doneItems.push(item);
    outputIndex += 1;
  }

  if (state.messageStarted) {
    writer.send(
      {
        type: "response.output_text.done",
        sequence_number: sequence++,
        item_id: state.messageId,
        output_index: outputIndex,
        content_index: 0,
        text: state.text,
      },
      "response.output_text.done",
    );
    writer.send(
      {
        type: "response.content_part.done",
        sequence_number: sequence++,
        item_id: state.messageId,
        output_index: outputIndex,
        content_index: 0,
        part: { type: "output_text", text: state.text, annotations: [] },
      },
      "response.content_part.done",
    );
    const item = messageItem(state.messageId, state.text, "completed");
    writer.send(
      {
        type: "response.output_item.done",
        sequence_number: sequence++,
        output_index: outputIndex,
        item,
      },
      "response.output_item.done",
    );
    doneItems.push(item);
    outputIndex += 1;
  }

  for (const call of state.calls) {
    const item = functionCallItem(call, "in_progress");
    writer.send(
      { type: "response.output_item.added", sequence_number: sequence++, output_index: outputIndex, item },
      "response.output_item.added",
    );
    writer.send(
      {
        type: "response.function_call_arguments.delta",
        sequence_number: sequence++,
        item_id: item.id,
        output_index: outputIndex,
        delta: call.arguments,
      },
      "response.function_call_arguments.delta",
    );
    writer.send(
      {
        type: "response.function_call_arguments.done",
        sequence_number: sequence++,
        item_id: item.id,
        output_index: outputIndex,
        arguments: call.arguments,
      },
      "response.function_call_arguments.done",
    );
    const completedItem = { ...item, status: "completed" } as ResponseOutputItem;
    writer.send(
      {
        type: "response.output_item.done",
        sequence_number: sequence++,
        output_index: outputIndex,
        item: completedItem,
      },
      "response.output_item.done",
    );
    doneItems.push(completedItem);
    outputIndex += 1;
  }

  const incomplete = state.finishReason === "length";
  const output: ResponseOutputItem[] = doneItems;

  const final = baseResponse(prepared, {
    id: state.id,
    status: incomplete ? "incomplete" : "completed",
    output,
    outputText: state.text,
    usage: toResponseUsage(state.usage ?? EMPTY_USAGE),
    finishReason: state.finishReason,
    sessionId: state.sessionId,
    agent: state.agent,
    variant: state.variant,
    reusedSession: state.reusedSession,
    nativeTools: state.nativeTools,
  });

  const type = incomplete ? "response.incomplete" : "response.completed";
  writer.send({ type, sequence_number: sequence++, response: final }, type);
}

/** Reasoning always occupies output index 0 when it is visible. */
function reasoningOutputIndex(): number {
  return 0;
}

/** The message follows the reasoning item when one was emitted. */
function messageOutputIndex(state: StreamState): number {
  return state.reasoningVisible ? 1 : 0;
}
