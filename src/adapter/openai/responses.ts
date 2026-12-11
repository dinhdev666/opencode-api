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
 * Not implemented, by design — these are rejected with `400
 * unsupported_parameter` instead of being silently dropped, because a 200 that
 * ignores what the caller asked for cannot be detected:
 *   - `previous_response_id` (no server-side response store; resend the `input`),
 *   - `include` (no encrypted reasoning state can be returned),
 *   - `store: true` (responses are never persisted; `store: false` is accepted
 *     and echoed, so the stateless pattern still works),
 *   - `logprobs` / `top_logprobs`, `modalities`, `audio`, `prediction`,
 *     `web_search_options` and the legacy `functions` / `function_call` pair,
 *     because the provider exposes none of those features.
 *
 * The generation knobs (`temperature`, `top_p`, `max_output_tokens`, the
 * penalties, `seed`, `logit_bias`) are accepted and recorded instead: answering
 * 400 for them would break most SDK clients, so they are reported through
 * `x_opencode.unapplied` on every response object.
 *
 * Other accepted-but-not-applied fields:
 *   - `truncation` is accepted and echoed as given (default `"disabled"`) but
 *     never applied: the gateway does not trim history.
 *   - `reasoning` items in `input` are validated and ignored: a caller may
 *     resend a previous response's `output` verbatim, but provider-side thinking
 *     state cannot be replayed.
 *   - `service_tier` and `user` are accepted for API compatibility and have no
 *     effect on the completion; `service_tier` is recorded and listed in
 *     `x_opencode.unapplied` like the other generation knobs. `text.format` is
 *     rendered into the prompt like the chat `response_format` (see "JSON
 *     output mode") and echoed back as `text: { format: … }`.
 */
import { randomUUID } from "node:crypto";
import type { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";
import { z } from "zod";
import { headerValue } from "../common/http.js";
import { recordAttachmentOmission } from "../common/media.js";
import { unixSeconds } from "../common/openai.js";
import { reasoningFromEffort } from "../common/reasoning.js";
import { normaliseArguments } from "../common/tools.js";
import { EMPTY_USAGE } from "../common/usage.js";
import {
  assertHonouredParameters,
  assertMediaRole,
  audioMime,
  completionCost,
  hasRenderableContent,
  rejectUnsupported,
  resolveMessageMedia,
  unappliedParameters,
  type MessageMediaDraft,
} from "./chat.js";
import { completionDeps, type AppContext } from "../../context.js";
import { ApiError, toApiError } from "../../errors.js";
import { createDisconnectSignal } from "../../http/disconnect.js";
import { SseWriter } from "../../http/sse.js";
import {
  createMediaBudget,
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
  .object({
    type: z.literal("input_image"),
    // OpenAI accepts `image_url` *or* a File-API `file_id`. The field has to be
    // declared for the documented `unsupported_file_reference` answer below: an
    // undeclared `file_id` failed the union and surfaced as a generic malformed
    // body, which an SDK cannot distinguish from its own bug.
    image_url: mediaUrl.optional(),
    file_id: z.string().optional(),
    detail: z.string().optional(),
  })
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

/**
 * Accepted `tool_choice` forms.
 *
 * The Responses API vocabulary this gateway can honour is the three keywords
 * plus the two spellings of a named function (`{type:"function",name}` and the
 * `{type:"function",function:{name}}` variant SDKs send). Anything else —
 * `allowed_tools`, an unknown string, the legacy `{type:"function"}` with no
 * name — used to be silently ignored while the response echoed the raw caller
 * value, so a 200 claimed a choice that was never applied. It is rejected with
 * `400 unsupported_parameter` instead, like the chat surface.
 */
const toolChoice = z.union([
  z.enum(["auto", "none", "required"]),
  z.object({ type: z.literal("function"), name: z.string().min(1) }).passthrough(),
  z
    .object({ type: z.literal("function"), function: z.object({ name: z.string().min(1) }).passthrough() })
    .passthrough(),
]);

const responsesRequest = z
  .object({
    // `.min(1)` matches the chat surface: an empty model used to reach
    // `ModelRegistry.resolve()` and answer 404 instead of 400.
    model: z.string().min(1),
    // The real API requires at least one input item: an empty array used to run
    // the upstream turn with an empty prompt and answer 200. The items themselves
    // are validated after parsing (see `parseInput`): as a union member their
    // failures collapse into one `param: "input"`, which named neither the item
    // nor the field and made a malformed long `input` array untriageable.
    input: z.union([z.string().trim().min(1), z.array(z.unknown()).min(1)]),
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
    // Declared so `.strip()` cannot swallow them: each one changes what the model
    // answers (a stored conversation to continue, a stored prompt template, or
    // queued/asynchronous execution), and the gateway can honour none of them.
    // Accepting them silently produced a `200 status:"completed"` run built only
    // from the literal `input`, which the caller could not detect.
    background: z.boolean().optional(),
    prompt: z.unknown().optional(),
    conversation: z.union([z.string(), z.record(z.string(), z.unknown())]).optional(),
    // Accepted for schema compatibility only; every one of them is rejected with
    // `unsupported_parameter` because the gateway cannot honour it.
    logprobs: z.boolean().optional(),
    modalities: z.array(z.string()).optional(),
    audio: z.unknown().optional(),
    prediction: z.unknown().optional(),
    web_search_options: z.unknown().optional(),
    functions: z.array(z.unknown()).optional(),
    function_call: z.union([z.string(), z.object({ name: z.string().min(1) }).passthrough()]).optional(),
    // Accepted for schema compatibility only, and rejected rather than dropped:
    // a caller that bounds the tool loop must not silently get an unbounded one.
    max_tool_calls: z.number().optional(),
    prompt_cache_key: z.string().optional(),
    safety_identifier: z.string().optional(),
    // Generation knobs: accepted and recorded, then reported through
    // `x_opencode.unapplied` because the OpenCode agent loop owns them.
    presence_penalty: z.number().optional(),
    frequency_penalty: z.number().optional(),
    seed: z.number().optional(),
    logit_bias: z.record(z.string(), z.number()).optional(),
  })
  .strip();

type RawResponsesRequest = z.infer<typeof responsesRequest>;
type InputItem = z.infer<typeof inputItem>;
/**
 * The parsed request, with `input` narrowed to validated items.
 *
 * `responsesRequest` deliberately accepts `unknown[]` for `input` and
 * `validateInput()` replaces it, so every consumer below sees a real `InputItem`
 * while a malformed element still names its own path in the 400.
 */
type ResponsesRequest = Omit<RawResponsesRequest, "input"> & { input: string | InputItem[] };

/**
 * The most specific issue behind a zod union failure.
 *
 * `input` is a union of `string` and `InputItem[]`, so the issue zod reports at
 * the top level is the union root whose message ("Invalid input") names neither
 * the item nor the field. Descending `errors` reaches the leaf a caller can act
 * on; the path is prefixed with the union's own path so it stays absolute.
 */
function deepestIssue(issue: z.core.$ZodIssue | undefined): z.core.$ZodIssue | undefined {
  if (issue === undefined) return undefined;
  const nested = (issue as { errors?: z.core.$ZodIssue[][] }).errors;
  if (!Array.isArray(nested)) return issue;
  for (const branch of nested) {
    const leaf = deepestIssue(branch[0]);
    if (leaf === undefined) continue;
    return leaf.path.length > 0 ? leaf : { ...leaf, path: issue.path };
  }
  return issue;
}

/** Validate every `input` item individually, so the 400 names its own path. */
function validateInput(body: RawResponsesRequest): ResponsesRequest {
  if (typeof body.input === "string") return { ...body, input: body.input };
  const items: InputItem[] = [];
  for (const [index, raw] of body.input.entries()) {
    const parsed = inputItem.safeParse(raw);
    if (!parsed.success) {
      const issue = deepestIssue(parsed.error.issues[0]);
      const suffix = issue !== undefined && issue.path.length > 0 ? `.${issue.path.join(".")}` : "";
      throw ApiError.badRequest(`${issue?.message ?? "Invalid input"} (at input.${index}${suffix})`, {
        code: "invalid_request",
        param: `input.${index}${suffix}`,
      });
    }
    items.push(parsed.data);
  }
  return { ...body, input: items };
}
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
  "background",
  "prompt",
  "conversation",
  "logprobs",
  "presence_penalty",
  "frequency_penalty",
  "seed",
  "logit_bias",
  "modalities",
  "audio",
  "prediction",
  "web_search_options",
  "functions",
  "function_call",
  // Declared in the schema below, so an SDK that serialises an untouched option
  // as `null` reaches the documented rejection (or the default) instead of a raw
  // zod type error. They were the only three optionals missing from this set,
  // which made the surface inconsistent about the same JSON value.
  "max_tool_calls",
  "prompt_cache_key",
  "safety_identifier",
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
  status: "in_progress" | "completed";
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
  status: "in_progress" | "completed" | "incomplete";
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

/**
 * The `text.format` object echoed back on every response payload.
 *
 * The real API echoes the format the caller asked for and defaults it to
 * `{ type: "text" }`; the gateway used to omit the field entirely, so a caller
 * could not tell whether its `text.format` had been read (see P9). `strict` is
 * deliberately absent: it is rejected before a response exists.
 */
interface TextFormatEcho {
  type: "text" | "json_object" | "json_schema";
  name?: string;
  schema?: Record<string, unknown>;
}

interface ResponseBody {
  id: string;
  object: "response";
  created_at: number;
  status: "in_progress" | "completed" | "incomplete" | "failed" | "cancelled";
  model: string;
  output: ResponseOutputItem[];
  output_text: string;
  usage: ResponseUsage | null;
  parallel_tool_calls: boolean;
  tool_choice: string;
  tools: Array<Record<string, unknown>>;
  temperature: number | null;
  top_p: number | null;
  text: TextFormatEcho;
  reasoning: { effort: string | null; summary: string | null };
  metadata: Record<string, unknown>;
  incomplete_details: { reason: string } | null;
  error: { code: string; message: string } | null;
  instructions: string | null;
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
    /** True when the orchestrator gave up on the turn (`cancelled`). */
    interrupted: boolean;
    /** Per-turn spend the orchestrator accumulated (P-22). */
    cost?: number;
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
  /** `text.format` the caller sent, echoed back like the real API does. */
  text: TextFormatEcho;
  reasoningEffort: string | null;
  reasoningSummary: string | null;
  /** `instructions` the caller sent, echoed back like the real API does. */
  instructions: string | null;
  /**
   * Generation knobs the caller supplied that the gateway recorded but could
   * not apply, in a stable order; empty when there were none.
   */
  unapplied: string[];
}

interface Prepared {
  request: InternalRequest;
  echo: ResponseEcho;
  /** True when the caller explicitly asked for reasoning output. */
  reasoningRequested: boolean;
  /**
   * Creation instant of the response, in Unix seconds.
   *
   * Captured once at the top of the route and carried here so both paths report
   * the same `created_at`: the streamed path used to stamp its own value after
   * model resolution, session creation and every attachment download, so the
   * same request answered a *later* creation time when it was retried with
   * `stream: true` (the gap could be the whole media-fetch budget). One response
   * object per turn means one creation instant, whichever way it is read.
   */
  createdAt: number;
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

/**
 * Reject every request field this surface cannot honour without changing the
 * shape of the response.
 *
 * The generation knobs (`temperature`, `top_p`, `max_output_tokens`, the
 * penalties, `seed`, `logit_bias`) stay accepted: they are recorded and echoed
 * back through `x_opencode.unapplied`, matching the chat and legacy-completions
 * surfaces. The rest gets a `400 unsupported_parameter` instead of a 200 that
 * silently drops it.
 */
function assertSupportedRequest(body: ResponsesRequest): void {
  assertHonouredParameters(body);
  if (body.previous_response_id != null) {
    throw ApiError.badRequest(
      "`previous_response_id` is not supported: the gateway keeps no response store; resend the full `input`.",
      { code: "unsupported_parameter", param: "previous_response_id" },
    );
  }
  if (body.include !== undefined && body.include.length > 0) {
    rejectUnsupported(
      "include",
      "the gateway keeps no response state and cannot return encrypted reasoning content",
    );
  }
  // Declared so `.strip()` cannot swallow them: a bound the gateway does not
  // apply must be reported, not silently ignored.
  if (body.max_tool_calls !== undefined) {
    rejectUnsupported(
      "max_tool_calls",
      "the tool loop is bounded by the upstream agent step budget, not by the caller",
    );
  }
  if (body.prompt_cache_key !== undefined) {
    rejectUnsupported("prompt_cache_key", "the gateway keeps no prompt cache of its own");
  }
  if (body.safety_identifier !== undefined) {
    rejectUnsupported("safety_identifier", "the gateway runs no provider-side safety screening");
  }
  // Same condition as `previous_response_id`: no store, so a referenced
  // conversation or prompt template cannot be read back.
  if (body.conversation !== undefined) {
    rejectUnsupported("conversation", "the gateway keeps no conversation store; resend the full `input`");
  }
  if (body.prompt !== undefined) {
    rejectUnsupported("prompt", "the gateway keeps no stored prompt templates; send the instructions inline");
  }
  if (body.background === true) {
    rejectUnsupported("background", "the gateway answers every request synchronously and keeps no response store");
  }
}

/**
 * Reject media content parts on an input message role that cannot carry them,
 * before the model is resolved and before any byte is fetched.
 *
 * P5: media is legal on a `user` input message and inside a
 * `function_call_output` (which re-homes it onto a synthetic user turn); an
 * `assistant` / `system` / `developer` message used to keep its media, have it
 * downloaded and budget-charged, and then lose it, because the orchestrator
 * forwards user-turn attachments only. The rejection mirrors the chat surface.
 */
function assertInputMediaRoles(input: ResponsesRequest["input"]): void {
  if (typeof input === "string") return;
  for (const item of input) {
    if (item.type === "function_call" || item.type === "function_call_output" || item.type === "item_reference") {
      // `function_call_output` handles its own media (see `mapInputItems`).
      continue;
    }
    if (typeof item.role !== "string" || !Array.isArray(item.content)) continue;
    const role = item.role as InternalMessage["role"];
    const parts = item.content as ContentPart[];
    assertMediaRole(role, parts.filter(isMediaPart).length, "input");
  }
}

// ------------------------------------------------------------------ routing ---

export function registerOpenAiResponsesRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.post("/v1/responses", async (request: FastifyRequest, reply: FastifyReply) => {
    const parsed = responsesRequest.safeParse(normaliseNullOptionals(request.body ?? {}));
    if (!parsed.success) {
      const invalidChoice = parsed.error.issues.find((issue) => issue.path[0] === "tool_choice");
      if (invalidChoice !== undefined) {
        // A `tool_choice` value outside the accepted vocabulary is an
        // unsupported parameter, not a malformed body: the chat surface answers
        // the same way for the same field.
        throw ApiError.badRequest(
          "`tool_choice` must be `auto`, `none`, `required`, or a named `function`.",
          { code: "unsupported_parameter", param: "tool_choice" },
        );
      }
      const issue = deepestIssue(parsed.error.issues[0]);
      const param = issue !== undefined && issue.path.length > 0 ? issue.path.join(".") : undefined;
      throw ApiError.badRequest(issue?.message ?? "Invalid request body.", {
        code: "invalid_request",
        ...(param !== undefined ? { param } : {}),
      });
    }

    const body = validateInput(parsed.data);
    assertSupportedRequest(body);
    assertInputMediaRoles(body.input);
    // The response is created here: `created_at` is a property of the response,
    // not of the frame or of the moment the turn happens to finish.
    const createdAt = unixSeconds();
    // The signal exists before normalisation so media downloads started while
    // mapping the input can be cancelled when the caller disconnects.
    const abort = createDisconnectSignal(request, reply);

    try {
      // Resolve the model before opening a stream so an unknown model is
      // reported as an HTTP 404 rather than as an in-stream error event. The
      // orchestrator needs the canonical id plus any `#variant` suffix; the raw
      // caller string is never forwarded or echoed.
      const resolved = await ctx.models.resolve(body.model);
      const prepared = await prepare(body, resolved, request, ctx, abort.signal, createdAt);

      if (body.stream === true) {
        await streamResponse(prepared, reply, ctx, abort.signal);
        return reply;
      }

      const collected = await ctx.completion.collect(prepared.request, completionDeps(ctx), {
        signal: abort.signal,
      });
      const output = buildOutput(collected.reasoning, collected.text, collected.calls, collected.finishReason);
      return reply.status(200).send(
        baseResponse(prepared, {
          id: newId("resp"),
          createdAt,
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
          cost: completionCost(collected),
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
  createdAt: number,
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
    // Appended one by one: `push(...array)` throws `RangeError` once the array
    // grows past the engine's argument limit (~125 000 elements), which a body
    // far below `bodyLimitBytes` can reach with minimal input items.
    for (const message of await mapInputItems(body.input, ctx, signal, budget)) {
      // A-03, mirroring COR-05 on `/v1/messages`: an item whose normalised form
      // carries no text, no attachment and no tool call is dropped, so
      // `input: [{role:"user",content:[]}]` and `input: [{type:"item_reference"}]`
      // cannot run a billed turn on the literal `"Continue."` fallback.
      if (hasRenderableContent(message)) messages.push(message);
    }
  }

  if (messages.length === 0) {
    throw ApiError.badRequest(
      "At least one input item must carry text, media or a tool call.",
      { code: "invalid_request", param: "input" },
    );
  }

  const tools: ToolDefinition[] = (body.tools ?? []).map((tool) => {
    // `strict: true` promises server-enforced conformance the gateway cannot
    // provide (the schema only reaches the prompt), so it is rejected instead of
    // disappearing — the same policy as `text.format.strict`.
    if (tool.strict === true) {
      rejectUnsupported("tools.strict", "the gateway cannot enforce a tool schema");
    }
    return {
      name: tool.name,
      parameters: tool.parameters ?? { type: "object", properties: {} },
      ...(tool.description !== undefined ? { description: tool.description } : {}),
    };
  });

  const choice = mapToolChoice(body.tool_choice);
  const reasoning = reasoningFromEffort(body.reasoning?.effort, "reasoning.effort");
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
    // Accepted and recorded, but not forwarded: OpenCode's agent loop owns the
    // sampling parameters and the generation budget. `x_opencode.unapplied`
    // tells the caller which of them the turn could not apply.
    ...(body.temperature !== undefined ? { temperature: body.temperature } : {}),
    ...(body.top_p !== undefined ? { topP: body.top_p } : {}),
    ...(body.max_output_tokens !== undefined ? { maxTokens: body.max_output_tokens } : {}),
    ...(body.service_tier !== undefined ? { serviceTier: body.service_tier } : {}),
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
    text: echoTextFormat(body.text?.format),
    reasoningEffort: reasoning?.effort ?? null,
    reasoningSummary: body.reasoning?.summary ?? null,
    instructions: body.instructions ?? null,
    unapplied: unappliedParameters(body),
  };

  return { request: internal, echo, reasoningRequested: reasoning?.enabled === true, createdAt };
}

/** Map the `input` array onto internal messages, preserving order. */
async function mapInputItems(
  items: InputItem[],
  ctx: AppContext,
  signal: AbortSignal,
  budget: MediaBudget,
): Promise<InternalMessage[]> {
  const messages: InternalMessage[] = [];
  const drafts: MessageMediaDraft[] = [];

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
      // Media inside an `output` array takes the same path as an Anthropic
      // `tool_result`: the bytes are resolved and attached to a synthetic user
      // turn (the only turn upstream forwards attachments for) while the tool
      // message keeps the `[<kind>: <mime>]` placeholder. Reducing the item with
      // `contentToText()` alone silently dropped an image the model never saw.
      const output = item.output;
      const media = Array.isArray(output) ? output.filter(isMediaPart) : [];
      if (media.length > 0) {
        // Reuse `messageDraft()` for the sources (so the bytes take exactly the
        // message-item path) and render the `[<kind>: <mime>]` markers the
        // Anthropic `tool_result` text carries, since a `role: "tool"` message
        // has no attachment slot of its own.
        const draft = messageDraft("user", media);
        drafts.push(draft);
        messages.push({
          role: "tool",
          text: [contentToText(output), ...media.map(mediaPlaceholder)]
            .filter((part) => part.length > 0)
            .join("\n"),
          toolCallId: item.call_id,
        });
        // The synthetic turn the resolved media rides on. `resolveMessageMedia`
        // fills this same object in place, so the declaration order is kept.
        messages.push(draft.message);
        continue;
      }
      messages.push({ role: "tool", text: contentToText(output), toolCallId: item.call_id });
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
    const draft = messageDraft(item.role, item.content);
    drafts.push(draft);
    // `resolveMessageMedia` fills the very same message object in place, so the
    // interleaving with the non-message turns above is preserved.
    messages.push(draft.message);
  }

  // One `resolveAttachments` call for the whole request: the per-item pools used
  // to run one after another, so N media messages cost the sum of their
  // download times instead of the maximum.
  await resolveMessageMedia(drafts, ctx.config, {
    signal,
    budget,
    field: "input",
    onOmit: (omission) => recordAttachmentOmission(ctx, omission),
  });
  return messages;
}

/**
 * Map one message-typed input item to a draft, without downloading its media.
 *
 * Validation stays here (a `file_id` reference is rejected before any fetch
 * starts); the actual resolution happens once for the whole request.
 *
 * Media is only legal on a `user` input message or inside a
 * `function_call_output` (which re-homes it onto a synthetic user turn, see
 * `mapInputItems`). Media on an `assistant` / `system` / `developer` message
 * would be downloaded, billed against the request budget and then dropped,
 * because the orchestrator forwards user-turn attachments only, so it is
 * rejected with the same `400 invalid_request` the chat surface returns.
 */
function messageDraft(
  role: "user" | "assistant" | "system" | "developer",
  content: string | ContentPart[],
): MessageMediaDraft {
  if (typeof content === "string") return { message: { role, text: content }, sources: [] };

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
      case "input_image": {
        assertImageDetail(part.detail);
        // Same rule as `input_file`: the gateway has no Files API, so a
        // `file_id`-only image gets the documented `unsupported_file_reference`
        // instead of the generic malformed-body error an undeclared field used to
        // produce.
        if (part.file_id !== undefined && part.image_url === undefined) {
          throw ApiError.badRequest(
            "`file_id` references are not supported: send `image_url` as a data URI or an `http(s)` URL.",
            { code: "unsupported_file_reference", param: "input" },
          );
        }
        media.push(urlSource(urlOf(part.image_url)));
        break;
      }
      case "input_file": {
        if (part.file_id !== undefined && part.file_data === undefined && part.file_url === undefined) {
          throw ApiError.badRequest(
            "`file_id` references are not supported: send `file_data` as base64/a data URI or a `file_url`.",
            { code: "unsupported_file_reference", param: "input" },
          );
        }
        // A part with no source at all used to build an empty `MediaSource` and
        // fail in the media layer as `invalid_attachment`; name the field instead.
        if (part.file_data === undefined && part.file_url === undefined) {
          throw ApiError.badRequest("`input_file` needs `file_data` (base64 or a data URI) or `file_url`.", {
            code: "invalid_request",
            param: "input",
          });
        }
        const source: MediaSource = {};
        if (part.file_data !== undefined) {
          if (isDataUri(part.file_data)) source.dataUri = part.file_data;
          else source.base64 = part.file_data;
        }
        if (part.file_url !== undefined) {
          // A `data:` URI is an inline payload, not something to fetch: handing it
          // to the URL resolver failed with "Unsupported attachment URL protocol".
          if (isDataUri(part.file_url)) source.dataUri = part.file_url;
          else source.url = part.file_url;
        }
        if (part.filename !== undefined) source.name = part.filename;
        media.push(source);
        break;
      }
      case "input_audio": {
        // Same normalisation as `/v1/chat/completions`: the two surfaces accept
        // the same `wav`/`mp3` enum, so building the MIME locally produced
        // `audio/mp3`/`audio/m4a` (not IANA types) for every payload sniffing
        // could not correct.
        const source: MediaSource = { mime: audioMime(part.input_audio.format) };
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

  assertMediaRole(role, media.length);

  return { message: { role, text: text.join("\n") }, sources: media };
}

/** A content part that carries media rather than text. */
type MediaContentPart = Extract<ContentPart, { type: "input_image" | "input_file" | "input_audio" | "video_url" }>;

/** Narrow a content part to the media-carrying subset the media pool can resolve. */
function isMediaPart(part: ContentPart): part is MediaContentPart {
  return (
    part.type === "input_image" || part.type === "input_file" || part.type === "input_audio" || part.type === "video_url"
  );
}

/** `data:<mime>;base64,...` → `<mime>`, when the payload carries one. */
function mimeOfDataUri(value: string | undefined): string | undefined {
  if (value === undefined || !isDataUri(value)) return undefined;
  const comma = value.indexOf(",");
  const header = comma === -1 ? value.slice(5) : value.slice(5, comma);
  const mime = header.split(";")[0];
  return mime !== undefined && mime.includes("/") ? mime : undefined;
}

/**
 * Prompt marker for one media part of a `function_call_output`.
 *
 * `role: "tool"` has no attachment slot, so the text names what was attached;
 * the bytes themselves travel on the synthetic user turn. The shape matches the
 * Anthropic surface's `mediaPlaceholder()`.
 */
function mediaPlaceholder(part: MediaContentPart): string {
  const marker = (kind: string, hint: string | undefined): string =>
    hint === undefined ? `[${kind}]` : `[${kind}: ${hint}]`;
  switch (part.type) {
    case "input_image":
      return marker("image", part.image_url === undefined ? undefined : mimeOfDataUri(urlOf(part.image_url)));
    case "input_file":
      return marker("document", mimeOfDataUri(part.file_data));
    case "input_audio":
      return marker("audio", audioMime(part.input_audio.format));
    case "video_url":
      return marker("video", mimeOfDataUri(urlOf(part.video_url)));
  }
}

/** `input_image.detail` values the gateway can honour: it always sends full media. */
function assertImageDetail(detail: string | undefined): void {
  if (detail === undefined || detail === "auto") return;
  throw ApiError.badRequest('`input_image.detail` must be "auto": this gateway cannot downscale media.', {
    code: "unsupported_parameter",
    param: "input",
  });
}

/**
 * Read a `url` field that may be a string or a `{url}` object.
 *
 * `undefined` is tolerated here because `input_image` now declares an optional
 * `image_url` (so a `file_id`-only part reaches its documented rejection instead
 * of failing the union); the resulting empty source is refused by the same
 * "has no source" check `input_file` uses.
 */
function urlOf(value: string | { url: string } | undefined): string {
  if (value === undefined) return "";
  return typeof value === "string" ? value : value.url;
}

/** URI schemes are case-insensitive, so `DATA:` is an inline payload too. */
function isDataUri(value: string): boolean {
  return /^data:/i.test(value);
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
  // `strict: true` promises server-enforced schema conformance the gateway
  // cannot provide: the schema is rendered into the prompt, exactly like the
  // chat `response_format`. Rejected rather than silently dropped, following
  // the `logprobs` policy.
  if (format.strict === true) {
    rejectUnsupported("text.format.strict", "the gateway cannot enforce a JSON schema");
  }
  return {
    type: "json_schema",
    ...(format.name !== undefined ? { name: format.name } : {}),
    ...(format.schema !== undefined ? { schema: format.schema } : {}),
  };
}

/** Render the validated `text.format` back into the wire shape of the response. */
function echoTextFormat(format: z.infer<typeof textFormat> | undefined): TextFormatEcho {
  if (format === undefined) return { type: "text" };
  if (format.type === "json_schema") {
    return {
      type: "json_schema",
      ...(format.name !== undefined ? { name: format.name } : {}),
      ...(format.schema !== undefined ? { schema: format.schema } : {}),
    };
  }
  return { type: format.type };
}

/** The name of a named-function `tool_choice`, whichever SDK spelling it used. */
function namedToolChoice(value: ResponsesRequest["tool_choice"]): string {
  if (value !== undefined && typeof value !== "string") {
    if ("name" in value && typeof value.name === "string") return value.name;
    if ("function" in value && typeof value.function === "object" && value.function !== null) {
      const nested = (value.function as { name?: unknown }).name;
      if (typeof nested === "string") return nested;
    }
  }
  // Unreachable for a validated request: every named form carries a name.
  return "";
}

function mapToolChoice(value: ResponsesRequest["tool_choice"]): InternalRequest["toolChoice"] | undefined {
  if (value === undefined) return undefined;
  if (typeof value === "string") return value;
  return { name: namedToolChoice(value) };
}

/** Render the validated `tool_choice` back into the vocabulary of the Responses API. */
function echoToolChoice(value: ResponsesRequest["tool_choice"]): string {
  if (value === undefined) return "auto";
  if (typeof value === "string") return value;
  return `function:${namedToolChoice(value)}`;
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
  //
  // `input_tokens` is the whole prompt: the upstream reports `input` as the
  // non-cached bucket and carries the cache hits in `cache.read` / `cache.write`,
  // so summing all three is what keeps
  // `input_tokens_details.cached_tokens` a subset of `input_tokens` and
  // `total_tokens` honest (P4). The Anthropic surface is deliberately different.
  const inputTokens = usage.inputTokens + usage.cacheReadTokens + usage.cacheWriteTokens;
  const outputTokens = usage.outputTokens + usage.reasoningTokens;
  return {
    input_tokens: inputTokens,
    output_tokens: outputTokens,
    total_tokens: inputTokens + outputTokens,
    input_tokens_details: { cached_tokens: usage.cacheReadTokens },
    output_tokens_details: { reasoning_tokens: usage.reasoningTokens },
  };
}

function reasoningItem(id: string, text: string, status: ReasoningItem["status"]): ReasoningItem {
  const summary: SummaryTextPart[] = text.length > 0 ? [{ type: "summary_text", text }] : [];
  const content: ReasoningTextPart[] = text.length > 0 ? [{ type: "reasoning_text", text }] : [];
  return { id, type: "reasoning", status, summary, content };
}

function messageItem(id: string, text: string, status: MessageItem["status"]): MessageItem {
  return {
    id,
    type: "message",
    status,
    role: "assistant",
    content: status === "in_progress" ? [] : [{ type: "output_text", text, annotations: [] }],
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
function buildOutput(reasoning: string, text: string, calls: ToolCall[], finishReason: FinishReason): ResponseOutputItem[] {
  const output: ResponseOutputItem[] = [];
  if (reasoning.length > 0) output.push(reasoningItem(newId("rs"), reasoning, "completed"));
  if (text.length > 0) {
    // An incomplete response carries an incomplete message item, exactly like the
    // streamed path, so the two forms agree. A cancelled turn is incomplete too.
    const status: MessageItem["status"] =
      incompleteReason(finishReason) === null && finishReason !== "cancelled" ? "completed" : "incomplete";
    output.push(messageItem(newId("msg"), text, status));
  }
  for (const call of calls) output.push(functionCallItem(call, "completed"));
  return output;
}

interface ResponseState {
  id: string;
  /** Unix seconds; constant for the whole response, whichever frame reports it. */
  createdAt: number;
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
  /** Per-turn spend the orchestrator accumulated, when it reported one (P-22). */
  cost?: number;
  /** Populated only for a `failed` response. */
  error?: { code: string; message: string } | null;
}

/** Why a finished turn is `incomplete`, or `null` when it completed. */
function incompleteReason(finishReason: FinishReason | undefined): string | null {
  if (finishReason === "length") return "max_output_tokens";
  if (finishReason === "content_filter") return "content_filter";
  return null;
}

/**
 * Wire status for a finished turn.
 *
 * `length` and `content_filter` are both `incomplete` (the real API reports a
 * filtered turn with `incomplete_details.reason: "content_filter"`); only
 * `error` fails.
 */
function responseStatus(finishReason: FinishReason): ResponseBody["status"] {
  if (finishReason === "error") return "failed";
  // A cancelled turn is its own wire status on the buffered path; the streamed
  // path has no `response.cancelled` event, so it reports the status inside the
  // terminal `response.incomplete` frame instead.
  if (finishReason === "cancelled") return "cancelled";
  if (incompleteReason(finishReason) !== null) return "incomplete";
  return "completed";
}

function baseResponse(prepared: Prepared, state: ResponseState): ResponseBody {
  const inProgress = state.status === "in_progress";
  const failed = state.status === "failed";
  const cancelled = !inProgress && !failed && state.finishReason === "cancelled";
  const incompleteReasonForTurn = inProgress || failed || cancelled ? null : incompleteReason(state.finishReason);
  const status: ResponseBody["status"] = inProgress
    ? "in_progress"
    : failed
      ? "failed"
      : cancelled
        ? "cancelled"
        : incompleteReasonForTurn !== null
          ? "incomplete"
          : "completed";

  return {
    id: state.id,
    object: "response",
    created_at: state.createdAt,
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
    text: prepared.echo.text,
    reasoning: { effort: prepared.echo.reasoningEffort, summary: prepared.echo.reasoningSummary },
    metadata: prepared.echo.metadata,
    incomplete_details: incompleteReasonForTurn !== null ? { reason: incompleteReasonForTurn } : null,
    error: state.error ?? null,
    instructions: prepared.echo.instructions,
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
      // A cancelled turn is not a completed one: flag it so a client that only
      // looks at `x_opencode` (the Anthropic surface flags the same condition)
      // can tell a truncated answer from a finished one.
      interrupted: state.finishReason === "cancelled",
      // Omitted when the orchestrator reported no spend, so a turn without one
      // keeps exactly its previous payload shape (P-22).
      ...(state.cost === undefined ? {} : { cost: state.cost }),
      // Omitted when the caller sent no unapplied generation knob, so payloads
      // that do not use them keep exactly their previous shape.
      ...(prepared.echo.unapplied.length > 0 ? { unapplied: [...prepared.echo.unapplied] } : {}),
    },
  };
}

// ---------------------------------------------------------------- streaming ---

interface StreamState {
  id: string;
  /** Unix seconds captured when the response started; never recomputed. */
  createdAt: number;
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
  /**
   * `output_index` recorded when the reasoning item was first announced.
   *
   * The index is a property of the announcement: recomputing it from the
   * current state (for example "reasoning is always 0") makes a
   * text-then-reasoning turn announce two items at index 0, emit the later
   * frames under the wrong index and close the stream with an `output[]` that
   * contradicts the frames the client already received.
   */
  reasoningIndex: number | undefined;
  /** True once the summary part has been closed, so it is closed exactly once. */
  reasoningClosed: boolean;
  /**
   * Reasoning text accumulated as fragments and joined once when it is reported.
   * Appending to one string on every delta made a long turn quadratic.
   */
  reasoningParts: string[];
  reasoningLength: number;
  messageId: string;
  messageStarted: boolean;
  /** `output_index` recorded when the message item was first announced. */
  messageIndex: number | undefined;
  /** Visible text fragments; joined once in `finaliseStream` / failure paths. */
  textParts: string[];
  textLength: number;
  calls: ToolCall[];
  usage: Usage | null;
  finishReason: FinishReason;
  /** Per-turn spend the orchestrator reported on the terminal event (P-22). */
  cost: number | undefined;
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
  const writer = new SseWriter(reply, {
    heartbeatMs: ctx.config.sseHeartbeatMs,
    drainTimeoutMs: ctx.config.sseDrainTimeoutMs,
  });
  // A writer that closed on a drain-deadline expiry must end the upstream turn
  // too: the reader is gone, so continuing to consume provider quota only bills
  // frames into a closed socket.
  const runSignal = AbortSignal.any([signal, writer.closedSignal]);
  ctx.metrics.activeStreams.inc({ surface: SURFACE });
  let opened = false;
  const ensureOpen = (): void => {
    if (opened) return;
    writer.open();
    opened = true;
  };
  const state: StreamState = {
    id: newId("resp"),
    // The route's instant, not a second `unixSeconds()` call here: this function
    // runs after model resolution, session creation and every attachment
    // download, so stamping again made the streamed `created_at` later than the
    // buffered one for the same request.
    createdAt: prepared.createdAt,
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
    reasoningIndex: undefined,
    reasoningClosed: false,
    reasoningParts: [],
    reasoningLength: 0,
    messageId: newId("msg"),
    messageStarted: false,
    messageIndex: undefined,
    textParts: [],
    textLength: 0,
    calls: [],
    usage: null,
    finishReason: "stop",
    cost: undefined,
    sequence: 0,
    ensureOpen,
  };

  try {
    const events = ctx.completion.run(prepared.request, completionDeps(ctx), { signal: runSignal });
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

/** Join the visible text fragments accumulated by the stream. */
function streamText(state: StreamState): string {
  return state.textParts.join("");
}

/** Join the reasoning fragments accumulated by the stream. */
function streamReasoning(state: StreamState): string {
  return state.reasoningParts.join("");
}

/** Terminal response object for a stream that failed after its first frames. */
function failedStreamResponse(
  prepared: Prepared,
  state: StreamState,
  error: { code: string; message: string },
): ResponseBody {
  // Same ordering rule as `finaliseStream`: the recorded announcement index,
  // not the order this function happens to rebuild the items in.
  const announced: Array<{ index: number; item: ResponseOutputItem }> = [];
  // Joined once for the whole object. This path runs once per failed turn (never
  // per frame), so the join is not on a hot path; the fragments exist because
  // appending to one string per delta was the quadratic shape.
  const reasoningText = streamReasoning(state);
  const text = streamText(state);
  if (state.reasoningVisible && state.reasoningLength > 0 && state.reasoningIndex !== undefined) {
    announced.push({
      index: state.reasoningIndex,
      item: reasoningItem(state.reasoningId, reasoningText, "completed"),
    });
  }
  if ((state.messageStarted || state.textLength > 0) && state.messageIndex !== undefined) {
    announced.push({ index: state.messageIndex, item: messageItem(state.messageId, text, "completed") });
  }
  announced.sort((left, right) => left.index - right.index);
  const output: ResponseOutputItem[] = announced.map((entry) => entry.item);
  for (const call of state.calls) output.push(functionCallItem(call, "completed"));

  return baseResponse(prepared, {
    id: state.id,
    createdAt: state.createdAt,
    status: "failed",
    output,
    outputText: text,
    // A turn that failed before the first usage event consumed upstream tokens
    // the gateway cannot see; reporting zeros asserted a cost that never
    // happened, so the honest value is `null` (the field is nullable).
    usage: state.usage === null ? null : toResponseUsage(state.usage),
    finishReason: state.finishReason,
    sessionId: state.sessionId,
    agent: state.agent,
    variant: state.variant,
    reusedSession: state.reusedSession,
    nativeTools: state.nativeTools,
    cost: state.cost,
    error,
  });
}

/**
 * Emit the spec-shaped terminal `response.failed` event first, then the legacy
 * flat `event: error` frame, both consuming the live counter.
 *
 * The order matches `docs/API.md` §2: a client that treats the first `error`
 * frame as terminal used to see it before `response.failed` and never received
 * the terminal response object carrying the final `output` and `error`.
 */
function sendFailure(writer: SseWriter, prepared: Prepared, state: StreamState, error: ApiError): void {
  emitFrame(writer, state, "response.failed", (sequence) => ({
    type: "response.failed",
    sequence_number: sequence,
    response: failedStreamResponse(prepared, state, { code: error.code, message: error.message }),
  }));
  emitFrame(writer, state, "error", (sequence) => errorFrame(error, sequence));
}

/** A pulled `start` event: the only event carrying the session identity. */
type StartEvent = Extract<CompletionEvent, { kind: "start" }>;

/**
 * Apply a `start` event to the streamed state.
 *
 * Extracted so the head frames can carry the real session identity (A-04): the
 * event is applied once right after the pre-flight error guard and again when
 * the event loop reaches it, so the assignment must stay idempotent.
 */
function applyStart(state: StreamState, event: StartEvent): void {
  state.sessionId = event.sessionId;
  state.agent = event.agent ?? state.agent;
  state.variant = event.variant ?? null;
  state.reusedSession = event.reusedSession;
  state.reasoningEnabled = event.reasoningEnabled;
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
      createdAt: state.createdAt,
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
  if (!first.done && first.value.kind === "error") {
    // The turn never started, so the session slot is still held: close the
    // generator so its `finally` releases it before the 4xx/5xx leaves.
    await closeIterator(iterator);
    throw first.value.error;
  }

  // A-04: `response.created` / `response.in_progress` carry the session
  // identity, so the already-pulled `start` event is applied to `state` before
  // they are emitted. The pre-flight guard above stays first, so a turn that
  // fails before its first real event still commits no head and the client sees
  // the HTTP status instead of a 200 SSE head with empty `x_opencode` fields.
  if (!first.done && first.value.kind === "start") applyStart(state, first.value);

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
          applyStart(state, event);
          break;

        case "reasoning_delta": {
          if (!state.reasoningEnabled && !state.reasoningRequested) break;
          state.reasoningVisible = true;
          if (!state.reasoningStarted) {
            state.reasoningStarted = true;
            // The index is fixed here and reused by every later frame and by the
            // terminal `output[]`; recomputing it would collide with the index of
            // an item that was opened first.
            const index = state.messageIndex === undefined ? 0 : state.messageIndex + 1;
            state.reasoningIndex = index;
            // Every output item is announced before its content: without this
            // frame a client building `output[]` from the stream sees a `.done`
            // for an index it never saw opened.
            emitFrame(writer, state, "response.output_item.added", (sequence) => ({
              type: "response.output_item.added",
              sequence_number: sequence,
              output_index: index,
              item: reasoningItem(state.reasoningId, "", "in_progress"),
            }));
            emitFrame(writer, state, "response.reasoning_summary_part.added", (sequence) => ({
              type: "response.reasoning_summary_part.added",
              sequence_number: sequence,
              item_id: state.reasoningId,
              output_index: index,
              summary_index: 0,
              part: { type: "summary_text", text: "" },
            }));
          }
          state.reasoningParts.push(event.text);
          state.reasoningLength += event.text.length;
          emitFrame(writer, state, "response.reasoning_summary_text.delta", (sequence) => ({
            type: "response.reasoning_summary_text.delta",
            sequence_number: sequence,
            item_id: state.reasoningId,
            output_index: state.reasoningIndex ?? 0,
            summary_index: 0,
            delta: event.text,
          }));
          break;
        }

        case "reasoning_end": {
          // A turn that does not surface reasoning is unaffected: the event is
          // ignored before anything is adopted (the same gate the delta branch
          // applies, and the same one `messagePayload()` uses).
          if (!state.reasoningEnabled && !state.reasoningRequested) break;
          if (event.text.length === 0) break;
          if (event.text.length > state.reasoningLength) {
            // Adopt the consolidated summary only when it is longer than what the
            // deltas already produced, mirroring `text_end` and
            // `collectCompletion()`. Upstream emits one `reasoning.ended` per step
            // carrying that step's snapshot, so adopting unconditionally truncated
            // the streamed reasoning to the last (shorter) step. The unseen suffix
            // still has to reach the delta channel, or a client accumulating
            // `response.reasoning_summary_text.delta` renders a truncated summary
            // while `response.reasoning_summary_text.done` carries the full text.
            const delta = event.text.slice(state.reasoningLength);
            if (!state.reasoningStarted) {
              // The provider sent the consolidated summary without deltas.
              state.reasoningStarted = true;
              state.reasoningVisible = true;
              const index = state.messageIndex === undefined ? 0 : state.messageIndex + 1;
              state.reasoningIndex = index;
              emitFrame(writer, state, "response.output_item.added", (sequence) => ({
                type: "response.output_item.added",
                sequence_number: sequence,
                output_index: index,
                item: reasoningItem(state.reasoningId, "", "in_progress"),
              }));
              emitFrame(writer, state, "response.reasoning_summary_part.added", (sequence) => ({
                type: "response.reasoning_summary_part.added",
                sequence_number: sequence,
                item_id: state.reasoningId,
                output_index: index,
                summary_index: 0,
                part: { type: "summary_text", text: "" },
              }));
            }
            state.reasoningParts = [event.text];
            state.reasoningLength = event.text.length;
            emitFrame(writer, state, "response.reasoning_summary_text.delta", (sequence) => ({
              type: "response.reasoning_summary_text.delta",
              sequence_number: sequence,
              item_id: state.reasoningId,
              output_index: state.reasoningIndex ?? 0,
              summary_index: 0,
              delta,
            }));
          }
          // The summary is closed once, by `finaliseStream`, when the turn is
          // over: closing it here would emit one `.done` per step for the same
          // `summary_index` and report the text accumulated so far, not the final
          // reasoning of the turn.
          break;
        }

        case "text_delta": {
          if (!state.messageStarted) {
            state.messageStarted = true;
            // The index is fixed at the announcement and reused everywhere, so a
            // reasoning item that arrives afterwards cannot steal index 0.
            const index = state.reasoningIndex === undefined ? 0 : state.reasoningIndex + 1;
            state.messageIndex = index;
            emitFrame(writer, state, "response.output_item.added", (sequence) => ({
              type: "response.output_item.added",
              sequence_number: sequence,
              output_index: index,
              item: messageItem(state.messageId, "", "in_progress"),
            }));
            emitFrame(writer, state, "response.content_part.added", (sequence) => ({
              type: "response.content_part.added",
              sequence_number: sequence,
              item_id: state.messageId,
              output_index: index,
              content_index: 0,
              part: { type: "output_text", text: "", annotations: [] },
            }));
          }
          state.textParts.push(event.text);
          state.textLength += event.text.length;
          emitFrame(writer, state, "response.output_text.delta", (sequence) => ({
            type: "response.output_text.delta",
            sequence_number: sequence,
            item_id: state.messageId,
            output_index: state.messageIndex ?? 0,
            content_index: 0,
            delta: event.text,
          }));
          break;
        }

        case "text_end": {
          if (event.text.length <= state.textLength) break;
          // The provider delivered the consolidated text instead of (or in
          // addition to) deltas: the message item and its content part still have
          // to be announced, or the final payload would carry `output_text` with
          // an empty `output`.
          if (!state.messageStarted) {
            state.messageStarted = true;
            const index = state.reasoningIndex === undefined ? 0 : state.reasoningIndex + 1;
            state.messageIndex = index;
            emitFrame(writer, state, "response.output_item.added", (sequence) => ({
              type: "response.output_item.added",
              sequence_number: sequence,
              output_index: index,
              item: messageItem(state.messageId, "", "in_progress"),
            }));
            emitFrame(writer, state, "response.content_part.added", (sequence) => ({
              type: "response.content_part.added",
              sequence_number: sequence,
              item_id: state.messageId,
              output_index: index,
              content_index: 0,
              part: { type: "output_text", text: "", annotations: [] },
            }));
          }
          // Only the suffix the deltas have not produced yet is emitted, so a
          // step-level snapshot can neither truncate the answer nor duplicate it.
          // Without this frame a client accumulating `response.output_text.delta`
          // renders a truncated (or, for a `text_end`-only turn, entirely empty)
          // answer while `response.output_text.done` carries the full text.
          //
          // The suffix is *appended* to the accumulation rather than replacing it
          // with the snapshot: the final payload is the text built from the delta
          // channel, so a snapshot that is not an extension of the deltas can no
          // longer make the client-accumulated answer disagree with
          // `response.output_text.done` (docs/ARCHITECTURE.md §4.3).
          const delta = event.text.slice(state.textLength);
          state.textParts.push(delta);
          state.textLength += delta.length;
          emitFrame(writer, state, "response.output_text.delta", (sequence) => ({
            type: "response.output_text.delta",
            sequence_number: sequence,
            item_id: state.messageId,
            output_index: state.messageIndex ?? 0,
            content_index: 0,
            delta,
          }));
          break;
        }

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
          state.cost = completionCost(event);
          break;

        case "error":
          sendFailure(writer, prepared, state, event.error);
          // Close the orchestrator generator: its cleanup is a `finally`
          // (`unsubscribe()` then `sessions.release(...)`), so returning without
          // this leaves the sticky-session record `busy: true` until the
          // generator happens to be collected. `for await` does this implicitly;
          // the manual iterator below does not.
          await closeIterator(iterator);
          return;

        default:
          break;
      }
      // Throttle the producer when the client is not reading: `send()` never
      // blocks, so without this wait a slow reader would grow the write queue
      // without bound (bounded by the writer's drain timeout).
      await writer.drain();
    }
  } catch (error) {
    sendFailure(writer, prepared, state, toApiError(error, "OpenCode completion failed."));
    await closeIterator(iterator);
    return;
  }

  finaliseStream(writer, prepared, state);
}

/**
 * Close the orchestrator generator, ignoring a failure raised by its cleanup.
 *
 * The turn is already being reported as failed, so an error from `return()`
 * must not replace the frame the caller is about to read.
 */
async function closeIterator(iterator: AsyncGenerator<CompletionEvent>): Promise<void> {
  try {
    await iterator.return(undefined);
  } catch {
    /* the turn is already failed */
  }
}

/** Emit the closing frames plus `response.completed` / `response.incomplete` / `response.failed`. */
function finaliseStream(writer: SseWriter, prepared: Prepared, state: StreamState): void {
  // Items already announced through `response.output_item.done`; the closing
  // `response.completed` payload must reuse these exact ids, shapes and indexes,
  // not regenerate them, or clients cannot correlate the stream with the result.
  const items: Array<{ index: number; item: ResponseOutputItem }> = [];
  /**
   * An announced item's closing frames, held back until every item is known.
   *
   * The blocks below are written in a fixed order (reasoning, message, function
   * calls), but an item's `output_index` is fixed when it is *announced*, and a
   * turn that emits text before its reasoning announces the message first. Sending
   * the held-back frames in block order then closed index 1 before index 0, while
   * the terminal `output[]` is sorted by index — a client reading the `.done`
   * frames and one reading the result object disagreed. The thunks keep each
   * item's internal frame order (text, part, item) and only the items are sorted.
   */
  const closings: Array<{ index: number; emit: () => void }> = [];

  const incompleteReasonForTurn = incompleteReason(state.finishReason);
  const failed = state.finishReason === "error";
  const cancelled = state.finishReason === "cancelled";
  const incomplete = !failed && !cancelled && incompleteReasonForTurn !== null;
  // An incomplete or cancelled response has an incomplete message item, matching
  // the real API.
  const messageStatus: MessageItem["status"] = incomplete || cancelled ? "incomplete" : "completed";

  if (state.reasoningVisible && state.reasoningIndex !== undefined) {
    const outputIndex = state.reasoningIndex;
    const reasoningText = streamReasoning(state);
    const reasoningClosed = state.reasoningClosed;
    // The summary is closed here rather than on every `reasoning_end`: upstream
    // emits one end event per step, and closing per step emitted several `.done`
    // frames for the same `summary_index`, each with a partial snapshot.
    state.reasoningClosed = true;
    const item = reasoningItem(state.reasoningId, reasoningText, "completed");
    closings.push({
      index: outputIndex,
      emit: () => {
        if (!reasoningClosed) {
          emitFrame(writer, state, "response.reasoning_summary_text.done", (sequence) => ({
            type: "response.reasoning_summary_text.done",
            sequence_number: sequence,
            item_id: state.reasoningId,
            output_index: outputIndex,
            summary_index: 0,
            text: reasoningText,
          }));
          emitFrame(writer, state, "response.reasoning_summary_part.done", (sequence) => ({
            type: "response.reasoning_summary_part.done",
            sequence_number: sequence,
            item_id: state.reasoningId,
            output_index: outputIndex,
            summary_index: 0,
            part: { type: "summary_text", text: reasoningText },
          }));
        }
        emitFrame(writer, state, "response.output_item.done", (sequence) => ({
          type: "response.output_item.done",
          sequence_number: sequence,
          output_index: outputIndex,
          item,
        }));
      },
    });
    items.push({ index: outputIndex, item });
  }

  if (state.messageStarted && state.messageIndex !== undefined) {
    const outputIndex = state.messageIndex;
    const text = streamText(state);
    const item = messageItem(state.messageId, text, messageStatus);
    closings.push({
      index: outputIndex,
      emit: () => {
        emitFrame(writer, state, "response.output_text.done", (sequence) => ({
          type: "response.output_text.done",
          sequence_number: sequence,
          item_id: state.messageId,
          output_index: outputIndex,
          content_index: 0,
          text,
        }));
        emitFrame(writer, state, "response.content_part.done", (sequence) => ({
          type: "response.content_part.done",
          sequence_number: sequence,
          item_id: state.messageId,
          output_index: outputIndex,
          content_index: 0,
          part: { type: "output_text", text, annotations: [] },
        }));
        emitFrame(writer, state, "response.output_item.done", (sequence) => ({
          type: "response.output_item.done",
          sequence_number: sequence,
          output_index: outputIndex,
          item,
        }));
      },
    });
    items.push({ index: outputIndex, item });
  }

  // Close the already-announced items in the order they were announced.
  for (const closing of [...closings].sort((left, right) => left.index - right.index)) closing.emit();

  // Function calls are the only items still opened at finalisation time, so they
  // continue the announcement order after whatever was emitted before.
  let nextIndex = items.reduce((highest, entry) => Math.max(highest, entry.index + 1), 0);
  for (const call of state.calls) {
    const outputIndex = nextIndex;
    nextIndex += 1;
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
    items.push({ index: outputIndex, item: completedItem });
  }

  // The terminal `output[]` follows the indexes the stream announced, not the
  // order this function happens to close the items in.
  items.sort((left, right) => left.index - right.index);
  const output: ResponseOutputItem[] = items.map((entry) => entry.item);
  const final = baseResponse(prepared, {
    id: state.id,
    createdAt: state.createdAt,
    status: failed
      ? "failed"
      : cancelled
        ? "cancelled"
        : incomplete
          ? "incomplete"
          : "completed",
    output,
    outputText: streamText(state),
    usage: toResponseUsage(state.usage ?? EMPTY_USAGE),
    finishReason: state.finishReason,
    sessionId: state.sessionId,
    agent: state.agent,
    variant: state.variant,
    reusedSession: state.reusedSession,
    nativeTools: state.nativeTools,
    cost: state.cost,
    error: failed ? FAILED_TURN : null,
  });

  // There is no `response.cancelled` streaming event in the Responses event set,
  // so a cancelled turn closes with `response.incomplete` and carries
  // `status: "cancelled"` (and `x_opencode.interrupted`) inside the payload.
  const type = failed ? "response.failed" : incomplete || cancelled ? "response.incomplete" : "response.completed";
  emitFrame(writer, state, type, (sequence) => ({ type, sequence_number: sequence, response: final }));

  if (failed) {
    // The flat error frame is kept for clients written against the previous
    // behaviour, but it follows the spec-shaped terminal event: a client that
    // stops at the first `error` frame must still have seen `response.failed`.
    emitFrame(writer, state, "error", (sequence) => errorFrame(FAILED_TURN, sequence));
  }
}
