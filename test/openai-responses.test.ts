/**
 * Unit tests for the OpenAI Responses API surface (`POST /v1/responses`).
 *
 * The upstream is fully scripted through `createTestContext`, so no live
 * OpenCode server is required.
 */
import http from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from "fastify";
import { registerOpenAiResponsesRoutes } from "../src/adapter/openai/responses.js";
import { requireApiKey } from "../src/auth.js";
import type { AppContext, CompletionRunner } from "../src/context.js";
import { ApiError, toApiError, toOpenAiError } from "../src/errors.js";
import { EMPTY_USAGE, type CompletionEvent, type InternalRequest, type Usage } from "../src/types/internal.js";
import { createTestContext, defaultScript, parseSse, type TestContextOptions } from "./helpers/context.js";

/** 1x1 transparent PNG. */
const PNG_BASE64 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
const PNG_DATA_URI = `data:image/png;base64,${PNG_BASE64}`;
const PNG_BUFFER = Buffer.from(PNG_BASE64, "base64");

/** Delay the media fixture applies to every response, in milliseconds. */
const MEDIA_DELAY_MS = 120;

const apps: FastifyInstance[] = [];

afterEach(async () => {
  while (apps.length > 0) {
    const app = apps.pop();
    if (app) await app.close();
  }
});

/**
 * Build a Fastify instance carrying the Responses route.
 *
 * `buildServer` registers every surface adapter, and those modules are owned by
 * parallel workstreams. This test only exercises the Responses surface, so it
 * mounts that route plus the same auth hook and OpenAI-shaped error rendering
 * the real server uses, keeping the unit test independent of the other files.
 *
 * `run` optionally replaces the scripted runner, which lets a test throw from
 * inside the completion stream itself.
 */
async function makeApp(
  options: TestContextOptions = {},
  run?: CompletionRunner["run"],
): Promise<FastifyInstance> {
  const base = createTestContext(options);
  const ctx: AppContext = run === undefined ? base : { ...base, completion: { ...base.completion, run } };
  const app = Fastify({ requestTimeout: 0, connectionTimeout: 0 });

  app.addHook("preHandler", requireApiKey(ctx.config));
  app.setErrorHandler((error: unknown, _request: FastifyRequest, reply: FastifyReply) => {
    const apiError = error instanceof ApiError ? error : toApiError(error, "Internal server error.");
    return reply.status(apiError.status).send(toOpenAiError(apiError));
  });
  registerOpenAiResponsesRoutes(app, ctx);

  await app.ready();
  apps.push(app);
  return app;
}

const AUTH = { authorization: "Bearer test-key" };

interface ResponseItem {
  id: string;
  type: string;
  status?: string;
  role?: string;
  content?: Array<{ type: string; text: string }>;
  summary?: Array<{ type: string; text: string }>;
  call_id?: string;
  name?: string;
  arguments?: string;
}

interface ResponsePayload {
  id: string;
  object: string;
  created_at: number;
  status: string;
  model: string;
  output: ResponseItem[];
  output_text: string;
  usage: {
    input_tokens: number;
    output_tokens: number;
    total_tokens: number;
    input_tokens_details: { cached_tokens: number };
    output_tokens_details: { reasoning_tokens: number };
  };
  parallel_tool_calls: boolean;
  tool_choice: string;
  tools: Array<Record<string, unknown>>;
  temperature: number | null;
  top_p: number | null;
  max_output_tokens: number | null;
  reasoning: { effort: string | null; summary: string | null };
  incomplete_details: { reason: string } | null;
  error: { code: string; message: string } | null;
  instructions: null;
  previous_response_id: null;
  store: boolean;
  truncation: string;
  x_opencode: {
    session_id: string;
    agent: string;
    variant: string | null;
    reused_session: boolean;
    native_tool_calls: unknown[];
  };
}

interface SseEvent {
  type: string;
  sequence_number: number;
  [key: string]: unknown;
}

function frames(body: string): Array<{ event?: string; json: SseEvent }> {
  return parseSse(body).map((frame) => ({
    ...(frame.event !== undefined ? { event: frame.event } : {}),
    json: JSON.parse(frame.data) as SseEvent,
  }));
}

function eventTypes(body: string): string[] {
  return parseSse(body).map((frame) => frame.event ?? "");
}

// ------------------------------------------------------------------- tests ---

describe("POST /v1/responses (non-streaming)", () => {
  it("answers a plain string input with a completed response object", async () => {
    let captured: InternalRequest | undefined;
    const app = await makeApp({ onRun: (request) => (captured = request) });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Say hello." },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ResponsePayload;

    expect(body.object).toBe("response");
    expect(body.status).toBe("completed");
    expect(body.id).toMatch(/^resp_[0-9a-f]{32}$/);
    expect(body.output_text).toBe("Hello world");
    expect(body.output).toHaveLength(1);
    expect(body.output[0]?.type).toBe("message");
    expect(body.output[0]?.role).toBe("assistant");
    expect(body.output[0]?.id).toMatch(/^msg_[0-9a-f]{32}$/);
    expect(body.output[0]?.content?.[0]).toEqual({ type: "output_text", text: "Hello world", annotations: [] });
    expect(body.usage).toMatchObject({
      input_tokens: 12,
      output_tokens: 4,
      total_tokens: 16,
      input_tokens_details: { cached_tokens: 0 },
      output_tokens_details: { reasoning_tokens: 0 },
    });
    expect(body.incomplete_details).toBeNull();
    expect(body.error).toBeNull();
    expect(body.x_opencode.session_id).toBe("ses_test");

    expect(captured?.surface).toBe("openai.responses");
    expect(captured?.model).toBe("opencode/deepseek-v4.1-flash-free");
    expect(captured?.messages).toEqual([{ role: "user", text: "Say hello." }]);
    expect(captured?.stream).toBe(false);
  });

  it("maps array input with input_text and input_image onto attachments", async () => {
    let captured: InternalRequest | undefined;
    const app = await makeApp({ onRun: (request) => (captured = request) });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: [
          {
            role: "user",
            content: [
              { type: "input_text", text: "What is in this picture?" },
              { type: "input_image", image_url: PNG_DATA_URI, detail: "high" },
            ],
          },
        ],
        unknown_field_that_must_be_ignored: true,
      },
    });

    expect(response.statusCode).toBe(200);
    expect(captured).toBeDefined();
    const message = captured?.messages.at(-1);
    expect(message?.role).toBe("user");
    expect(message?.text).toBe("What is in this picture?");
    expect(message?.attachments).toHaveLength(1);
    const attachment = message?.attachments?.[0];
    expect(attachment?.kind).toBe("image");
    expect(attachment?.mime).toBe("image/png");
    expect(attachment?.data).toBe(PNG_BASE64);
  });

  it("maps text.format onto the internal JSON output request", async () => {
    const captured: InternalRequest[] = [];
    const app = await makeApp({ onRun: (request) => captured.push(request) });

    await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "hi", text: { format: { type: "json_object" } } },
    });
    await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: "hi",
        text: { format: { type: "json_schema", name: "answer", schema: { type: "object" } } },
      },
    });

    expect(captured[0]?.responseFormat).toEqual({ type: "json_object" });
    expect(captured[1]?.responseFormat).toEqual({ type: "json_schema", name: "answer", schema: { type: "object" } });
  });

  it("rejects an input_file that only carries a file_id", async () => {
    const app = await makeApp();

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: [
          {
            role: "user",
            content: [{ type: "input_text", text: "read this" }, { type: "input_file", file_id: "file-abc" }],
          },
        ],
      },
    });

    expect(response.statusCode).toBe(400);
    expect((response.json() as { error: { code: string } }).error.code).toBe("unsupported_file_reference");
  });

  it("turns instructions into a leading system message", async () => {
    let captured: InternalRequest | undefined;
    const app = await makeApp({ onRun: (request) => (captured = request) });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        instructions: "You are terse.",
        input: "Say hello.",
      },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ResponsePayload;
    expect(body.instructions).toBeNull();
    expect(captured?.messages).toEqual([
      { role: "system", text: "You are terse." },
      { role: "user", text: "Say hello." },
    ]);
  });

  it("forwards headers, tools, reasoning effort and max_output_tokens", async () => {
    let captured: InternalRequest | undefined;
    const app = await makeApp({ onRun: (request) => (captured = request) });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: { ...AUTH, "x-conversation-id": "conv_42", "x-opencode-agent": "plan" },
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: "Use the tool.",
        max_output_tokens: 512,
        temperature: 0.3,
        top_p: 0.9,
        parallel_tool_calls: false,
        metadata: { trace: "abc" },
        reasoning: { effort: "high", summary: "concise" },
        tools: [{ type: "function", name: "lookup", description: "Look something up" }],
        tool_choice: "required",
      },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ResponsePayload;

    expect(captured?.conversationKey).toBe("conv_42");
    expect(captured?.agent).toBe("plan");
    expect(captured?.maxTokens).toBe(512);
    expect(captured?.temperature).toBe(0.3);
    expect(captured?.topP).toBe(0.9);
    expect(captured?.toolChoice).toBe("required");
    expect(captured?.parallelToolCalls).toBe(false);
    expect(captured?.reasoning).toEqual({ enabled: true, effort: "high" });
    expect(captured?.tools).toEqual([
      { name: "lookup", description: "Look something up", parameters: { type: "object", properties: {} } },
    ]);

    expect(body.max_output_tokens).toBe(512);
    expect(body.temperature).toBe(0.3);
    expect(body.top_p).toBe(0.9);
    expect(body.parallel_tool_calls).toBe(false);
    expect(body.tool_choice).toBe("required");
    expect(body.reasoning).toEqual({ effort: "high", summary: "concise" });
    expect(body.tools).toHaveLength(1);
    expect(body.store).toBe(false);
    expect(body.truncation).toBe("disabled");
  });

  it("emits one function_call item per tool call", async () => {
    const app = await makeApp({
      script: (): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 5, outputTokens: 7, totalTokens: 12 };
        return [
          { kind: "start", sessionId: "ses_tools", messageId: "msg_t", model: "opencode/deepseek-v4.1-flash-free", agent: "build", reusedSession: false, reasoningEnabled: false },
          { kind: "tool_calls", calls: [{ id: "call_1", name: "lookup", arguments: '{"q":"x"}' }] },
          { kind: "end", finishReason: "tool_calls", usage, messageId: "msg_t" },
        ];
      },
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Use the tool." },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ResponsePayload;
    expect(body.status).toBe("completed");
    expect(body.output_text).toBe("");
    expect(body.output).toHaveLength(1);
    const item = body.output[0];
    expect(item?.type).toBe("function_call");
    expect(item?.id).toMatch(/^fc_[0-9a-f]{32}$/);
    expect(item?.status).toBe("completed");
    expect(item?.call_id).toBe("call_1");
    expect(item?.name).toBe("lookup");
    expect(item?.arguments).toBe('{"q":"x"}');
  });

  it("reports an incomplete response when the model hit the token limit", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 3, outputTokens: 8, totalTokens: 11 };
        return [
          { kind: "start", sessionId: "ses_len", messageId: "msg_len", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
          { kind: "text_delta", text: "truncated", ordinal: 0 },
          { kind: "end", finishReason: "length", usage, messageId: "msg_len" },
        ];
      },
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Count forever.", max_output_tokens: 8 },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ResponsePayload;
    expect(body.status).toBe("incomplete");
    expect(body.incomplete_details).toEqual({ reason: "max_output_tokens" });
    expect(body.output_text).toBe("truncated");
    expect(body.max_output_tokens).toBe(8);
    expect(body.output).toHaveLength(1);
    expect(body.output[0]?.status).toBe("completed");
  });

  it("surfaces reasoning as a reasoning item when requested", async () => {
    const app = await makeApp({
      script: (): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 4, outputTokens: 9, reasoningTokens: 6, totalTokens: 19 };
        return [
          { kind: "start", sessionId: "ses_r", messageId: "msg_r", model: "opencode/deepseek-v4.1-flash-free", agent: "build", reusedSession: false, reasoningEnabled: true },
          { kind: "reasoning_delta", text: "thinking hard", ordinal: 0 },
          { kind: "reasoning_end", text: "thinking hard", ordinal: 0 },
          { kind: "text_delta", text: "answer", ordinal: 0 },
          { kind: "end", finishReason: "stop", usage, messageId: "msg_r" },
        ];
      },
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: "Think.",
        reasoning: { effort: "high" },
      },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ResponsePayload;
    expect(body.output).toHaveLength(2);
    const reasoning = body.output[0];
    expect(reasoning?.type).toBe("reasoning");
    expect(reasoning?.id).toMatch(/^rs_[0-9a-f]{32}$/);
    expect(reasoning?.summary).toEqual([{ type: "summary_text", text: "thinking hard" }]);
    expect(body.output[1]?.type).toBe("message");
    expect(body.usage.output_tokens_details.reasoning_tokens).toBe(6);
  });

  it("rejects a body without input with 400", async () => {
    const app = await makeApp();

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free" },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as { error: { type: string; code: string; param: string | null } };
    expect(body.error.type).toBe("invalid_request_error");
    expect(body.error.code).toBe("invalid_request");
    expect(body.error.param).toBe("input");
  });

  it("rejects a body without model with 400", async () => {
    const app = await makeApp();

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { input: "hello" },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as { error: { param: string | null } };
    expect(body.error.param).toBe("model");
  });

  it("forwards the canonical model and the #variant suffix, and echoes the canonical id", async () => {
    let captured: InternalRequest | undefined;
    const app = await makeApp({ onRun: (request) => (captured = request) });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free#high", input: "Say hello." },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ResponsePayload;
    expect(captured?.model).toBe("opencode/deepseek-v4.1-flash-free");
    expect(captured?.variant).toBe("high");
    expect(body.model).toBe("opencode/deepseek-v4.1-flash-free");
  });

  it("treats an explicit top-level null on optional fields as absent", async () => {
    const captured: InternalRequest[] = [];
    const app = await makeApp({ onRun: (request) => captured.push(request) });

    const nullish = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: "hi",
        instructions: null,
        stream: null,
        temperature: null,
        top_p: null,
        max_output_tokens: null,
        metadata: null,
        parallel_tool_calls: null,
        truncation: null,
        tools: null,
        tool_choice: null,
        text: null,
        reasoning: null,
        include: null,
        user: null,
      },
    });
    const plain = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "hi" },
    });

    expect(nullish.statusCode).toBe(200);
    expect(plain.statusCode).toBe(200);
    expect(captured).toHaveLength(2);
    expect(captured[0]).toEqual(captured[1]);
  });

  it("folds reasoning tokens into output_tokens and keeps total = input + output", async () => {
    const usage: Usage = { ...EMPTY_USAGE, inputTokens: 10, outputTokens: 5, reasoningTokens: 3, totalTokens: 18 };
    const app = await makeApp({
      script: (request): CompletionEvent[] => [
        { kind: "start", sessionId: "ses_usage", messageId: "msg_usage", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: true },
        { kind: "reasoning_delta", text: "think", ordinal: 0 },
        { kind: "reasoning_end", text: "think", ordinal: 0 },
        { kind: "text_delta", text: "answer", ordinal: 0 },
        { kind: "end", finishReason: "stop", usage, messageId: "msg_usage" },
      ],
    });
    const payload = {
      model: "opencode/deepseek-v4.1-flash-free",
      input: "Think.",
      reasoning: { effort: "high" },
    };

    const buffered = await app.inject({ method: "POST", url: "/v1/responses", headers: AUTH, payload });
    expect(buffered.statusCode).toBe(200);
    const bufferedBody = buffered.json() as ResponsePayload;
    expect(bufferedBody.usage).toMatchObject({
      input_tokens: 10,
      output_tokens: 8,
      total_tokens: 18,
      output_tokens_details: { reasoning_tokens: 3 },
    });
    expect(bufferedBody.usage.input_tokens + bufferedBody.usage.output_tokens).toBe(bufferedBody.usage.total_tokens);

    const streamed = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { ...payload, stream: true },
    });
    expect(streamed.statusCode).toBe(200);
    const streamedBody = frames(streamed.payload).at(-1)?.json["response"] as ResponsePayload;
    expect(streamedBody.usage).toMatchObject({ input_tokens: 10, output_tokens: 8, total_tokens: 18 });
    expect(streamedBody.usage.output_tokens_details.reasoning_tokens).toBe(3);
    expect(streamedBody.usage.input_tokens + streamedBody.usage.output_tokens).toBe(streamedBody.usage.total_tokens);
  });

  it("reports a failed turn as status failed with an error object", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 3, outputTokens: 2, totalTokens: 5 };
        return [
          { kind: "start", sessionId: "ses_fail", messageId: "msg_fail", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
          { kind: "text_delta", text: "partial", ordinal: 0 },
          { kind: "end", finishReason: "error", usage, messageId: "msg_fail" },
        ];
      },
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Go." },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ResponsePayload;
    expect(body.status).toBe("failed");
    expect(body.error).toEqual({
      code: "upstream_error",
      message: "The upstream completion ended with an error.",
    });
    expect(body.incomplete_details).toBeNull();
    expect(body.output_text).toBe("partial");
  });

  it("accepts an echoed reasoning input item and ignores it", async () => {
    let captured: InternalRequest | undefined;
    const app = await makeApp({ onRun: (request) => (captured = request) });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: [
          {
            type: "reasoning",
            id: "rs_0123456789abcdef",
            summary: [{ type: "summary_text", text: "thought" }],
            content: [{ type: "reasoning_text", text: "thought" }],
            encrypted_content: null,
          },
          { role: "user", content: "Next." },
        ],
      },
    });

    expect(response.statusCode).toBe(200);
    // The gateway has nowhere to store provider-side thinking state, so the
    // item is validated and dropped instead of being rejected (same policy as
    // the Anthropic surface's `thinking`/`redacted_thinking` blocks).
    expect(captured?.messages).toHaveLength(1);
    expect(captured?.messages[0]).toMatchObject({ role: "user", text: "Next." });
  });

  it("accepts its own reasoning output fed back as input", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 4, outputTokens: 2, reasoningTokens: 3, totalTokens: 9 };
        return [
          {
            kind: "start",
            sessionId: "ses_round_trip",
            messageId: "msg_round_trip",
            model: request.model,
            agent: "build",
            reusedSession: false,
            reasoningEnabled: true,
          },
          { kind: "reasoning_delta", text: "thought", ordinal: 0 },
          { kind: "reasoning_end", text: "thought", ordinal: 0, messageId: "msg_round_trip" },
          { kind: "text_delta", text: "Answer", ordinal: 0 },
          { kind: "end", finishReason: "stop", usage, messageId: "msg_round_trip" },
        ];
      },
    });

    const first = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: "Think.",
        reasoning: { effort: "high" },
      },
    });
    expect(first.statusCode).toBe(200);
    const firstBody = first.json() as ResponsePayload;
    expect(firstBody.output.map((item) => item.type)).toEqual(["reasoning", "message"]);

    // The documented stateless pattern: the previous `output` becomes `input`.
    const second = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: firstBody.output },
    });

    expect(second.statusCode).toBe(200);
    expect((second.json() as ResponsePayload).status).toBe("completed");
  });

  it("still rejects a genuinely unknown input item type with 400", async () => {
    const app = await makeApp();

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: [{ type: "bogus", id: "x" }, { role: "user", content: "Hi" }],
      },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as { error: { code: string; param: string } };
    expect(body.error.code).toBe("invalid_request");
    // The outer `string | array` union reports the failure at `input`, not at the
    // offending item index: zod collapses the per-item issue into the union.
    expect(body.error.param).toBe("input");
  });
});

describe("POST /v1/responses (streaming)", () => {
  it("reports a failure raised before the first event with a real HTTP status", async () => {
    const app = await makeApp({
      script: () => {
        // Same class of pre-flight failure as an unavailable upstream event
        // stream: it surfaces while the orchestrator prepares the turn.
        throw new ApiError(503, "overloaded_error", "event stream unavailable", {
          code: "event_stream_unavailable",
        });
      },
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "hi", stream: true },
    });

    // The SSE head must not be committed before the first event is known.
    expect(response.statusCode).toBe(503);
    expect(response.headers["content-type"]).toContain("application/json");
  });

  it("reports a yielded first-event error with a real HTTP status", async () => {
    const app = await makeApp({
      script: (): CompletionEvent[] => [
        // The orchestrator turns a pre-flight throw into a yielded `error`
        // event, so the adapter must inspect the first event itself.
        {
          kind: "error",
          error: ApiError.unavailable("OpenCode event stream is not connected.", {
            code: "event_stream_unavailable",
          }),
        },
      ],
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "hi", stream: true },
    });

    expect(response.statusCode).toBe(503);
    expect(response.headers["content-type"]).toContain("application/json");
    expect((response.json() as { error: { code: string } }).error.code).toBe("event_stream_unavailable");
    // No part of the SSE sequence may have been written.
    expect(response.body).not.toContain("response.created");
    expect(response.body).not.toContain("response.in_progress");
    expect(response.body).not.toContain("response.failed");
  });

  it("emits the typed event sequence with monotonic sequence numbers", async () => {
    const app = await makeApp({
      script: (): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 6, outputTokens: 10, reasoningTokens: 2, totalTokens: 18 };
        return [
          { kind: "start", sessionId: "ses_stream", messageId: "msg_stream", model: "opencode/deepseek-v4.1-flash-free", variant: "high", agent: "build", reusedSession: true, reasoningEnabled: true },
          { kind: "reasoning_delta", text: "think", ordinal: 0 },
          { kind: "reasoning_end", text: "think", ordinal: 0 },
          { kind: "text_delta", text: "He", ordinal: 0 },
          { kind: "text_delta", text: "llo", ordinal: 0 },
          { kind: "tool_calls", calls: [{ id: "call_9", name: "lookup", arguments: '{"q":"y"}' }] },
          { kind: "end", finishReason: "tool_calls", usage, messageId: "msg_stream" },
        ];
      },
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: "Stream please.",
        stream: true,
        reasoning: { effort: "high" },
      },
    });

    expect(response.statusCode).toBe(200);
    expect(response.headers["content-type"]).toContain("text/event-stream");

    const parsed = frames(response.payload);
    expect(parsed.some((frame) => frame.json["type"] === "response.completed")).toBe(true);
    expect(parsed.every((frame) => frame.event === frame.json["type"])).toBe(true);
    expect(parsed.map((frame) => frame.json.sequence_number)).toEqual(
      parsed.map((_, index) => index),
    );
    expect(parsed.every((frame) => frame.json["type"] !== "[DONE]")).toBe(true);

    expect(eventTypes(response.payload)).toEqual([
      "response.created",
      "response.in_progress",
      "response.reasoning_summary_part.added",
      "response.reasoning_summary_text.delta",
      "response.reasoning_summary_text.done",
      "response.reasoning_summary_part.done",
      "response.output_item.added",
      "response.content_part.added",
      "response.output_text.delta",
      "response.output_text.delta",
      "response.output_item.done",
      "response.output_text.done",
      "response.content_part.done",
      "response.output_item.done",
      "response.output_item.added",
      "response.function_call_arguments.delta",
      "response.function_call_arguments.done",
      "response.output_item.done",
      "response.completed",
    ]);

    const created = parsed[0]?.json["response"] as ResponsePayload;
    expect((parsed[0]?.json["response"] as Record<string, unknown>)["status"]).toBe("in_progress");
    expect(created.output).toEqual([]);

    const completed = parsed.at(-1)?.json["response"] as ResponsePayload;
    expect(completed.status).toBe("completed");
    expect(completed.output_text).toBe("Hello");
    expect(completed.output.map((item) => item.type)).toEqual(["reasoning", "message", "function_call"]);
    expect(completed.output[2]?.arguments).toBe('{"q":"y"}');
    expect(completed.x_opencode.session_id).toBe("ses_stream");
    expect(completed.x_opencode.variant).toBe("high");
    expect(completed.x_opencode.reused_session).toBe(true);
    expect(completed.usage.output_tokens_details.reasoning_tokens).toBe(2);

    const deltas = parsed.filter((frame) => frame.json["type"] === "response.output_text.delta");
    expect(deltas.map((frame) => frame.json["delta"])).toEqual(["He", "llo"]);
    expect(deltas.map((frame) => frame.json["output_index"])).toEqual([1, 1]);
  });

  it("emits response.incomplete when the scripted finish reason is length", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 2, outputTokens: 5, totalTokens: 7 };
        return [
          { kind: "start", sessionId: "ses_cut", messageId: "msg_cut", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
          { kind: "text_delta", text: "partial", ordinal: 0 },
          { kind: "end", finishReason: "length", usage, messageId: "msg_cut" },
        ];
      },
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Go.", stream: true, max_output_tokens: 4 },
    });

    expect(response.statusCode).toBe(200);
    const parsed = frames(response.payload);
    const types = parsed.map((frame) => frame.json["type"]);
    expect(types).toContain("response.incomplete");
    expect(types).not.toContain("response.completed");

    const final = parsed.at(-1)?.json["response"] as ResponsePayload;
    expect(final.status).toBe("incomplete");
    expect(final.incomplete_details).toEqual({ reason: "max_output_tokens" });
    expect(final.output_text).toBe("partial");
  });

  it("emits a typed error frame when the completion fails", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => [
        { kind: "start", sessionId: "ses_err", messageId: "msg_err", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
        { kind: "error", error: new ApiError(502, "upstream_error", "boom") },
      ],
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Go.", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const parsed = frames(response.payload);
    const errorFrame = parsed.find((frame) => frame.event === "error");
    expect(errorFrame).toBeDefined();
    expect(errorFrame?.json["type"]).toBe("error");
    expect(errorFrame?.json["message"]).toBe("boom");
    expect(errorFrame?.json["code"]).toBe("upstream_error");
    expect(errorFrame?.json["param"]).toBeNull();
    expect(parsed.some((frame) => frame.json["type"] === "response.completed")).toBe(false);
  });

  it("ends a failed turn with a terminal response.failed event", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 3, outputTokens: 2, totalTokens: 5 };
        return [
          { kind: "start", sessionId: "ses_fail_stream", messageId: "msg_fail_stream", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
          { kind: "text_delta", text: "partial", ordinal: 0 },
          { kind: "end", finishReason: "error", usage, messageId: "msg_fail_stream" },
        ];
      },
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Go.", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const parsed = frames(response.payload);
    const terminal = parsed.at(-1);
    expect(terminal?.event).toBe("response.failed");
    expect(terminal?.json["type"]).toBe("response.failed");
    const body = terminal?.json["response"] as ResponsePayload;
    expect(body.status).toBe("failed");
    expect(body.error).toEqual({
      code: "upstream_error",
      message: "The upstream completion ended with an error.",
    });
    expect(body.output_text).toBe("partial");
    // The flat `error` frame is kept next to the spec-shaped terminal event.
    expect(parsed.some((frame) => frame.event === "error")).toBe(true);
    expect(parsed.map((frame) => frame.json.sequence_number)).toEqual(parsed.map((_, index) => index));
  });

  it("keeps sequence numbers contiguous when the completion generator throws", async () => {
    const app = await makeApp({}, async function* (request: InternalRequest): AsyncGenerator<CompletionEvent> {
      yield {
        kind: "start",
        sessionId: "ses_throw",
        messageId: "msg_throw",
        model: request.model,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      };
      throw new ApiError(502, "upstream_error", "boom");
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Go.", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const parsed = frames(response.payload);
    const numbers = parsed.map((frame) => frame.json.sequence_number);
    expect(numbers).not.toContain(Number.MAX_SAFE_INTEGER);
    expect(numbers).toEqual(numbers.map((_, index) => index));
    expect(parsed.at(-1)?.event).toBe("response.failed");
  });

  it("keeps the live counter when the stream fails after its first frames", async () => {
    // The first serialisation of this tool call throws, aborting
    // `finaliseStream` and routing the failure through the outer stream catch;
    // the second serialisation (of the `response.failed` payload) succeeds.
    let serialisations = 0;
    const flakyArguments = {
      toJSON: (): string => {
        serialisations += 1;
        if (serialisations === 1) throw new Error("unserialisable frame");
        return "{}";
      },
    };
    const app = await makeApp({
      script: (request): CompletionEvent[] => [
        { kind: "start", sessionId: "ses_outer", messageId: "msg_outer", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
        { kind: "tool_calls", calls: [{ id: "call_1", name: "lookup", arguments: flakyArguments as unknown as string }] },
        { kind: "end", finishReason: "stop", usage: { ...EMPTY_USAGE }, messageId: "msg_outer" },
      ],
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Go.", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const parsed = frames(response.payload);
    const numbers = parsed.map((frame) => frame.json.sequence_number);
    expect(numbers).not.toContain(Number.MAX_SAFE_INTEGER);
    expect(numbers).toEqual(numbers.map((_, index) => index));
    expect(parsed.at(-1)?.event).toBe("response.failed");
  });

  it("surfaces a consolidated reasoning summary sent without deltas", async () => {
    const app = await makeApp({
      script: (): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 4, outputTokens: 3, reasoningTokens: 5, totalTokens: 12 };
        return [
          { kind: "start", sessionId: "ses_r2", messageId: "msg_r2", model: "opencode/deepseek-v4.1-flash-free", agent: "build", reusedSession: false, reasoningEnabled: true },
          { kind: "reasoning_end", text: "summary only", ordinal: 0 },
          { kind: "end", finishReason: "stop", usage, messageId: "msg_r2" },
        ];
      },
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Think.", stream: true, reasoning: { effort: "low" } },
    });

    expect(response.statusCode).toBe(200);
    const types = eventTypes(response.payload);
    expect(types).toContain("response.reasoning_summary_part.added");
    expect(types).toContain("response.reasoning_summary_text.done");
    expect(types).toContain("response.reasoning_summary_part.done");
    // The part must be closed after its text, before the closing response.
    expect(types.indexOf("response.reasoning_summary_part.done")).toBeGreaterThan(
      types.indexOf("response.reasoning_summary_text.done"),
    );
    expect(types.indexOf("response.reasoning_summary_part.done")).toBeLessThan(types.indexOf("response.completed"));
    const final = frames(response.payload).at(-1)?.json["response"] as ResponsePayload;
    expect(final.output).toHaveLength(1);
    expect(final.output[0]?.type).toBe("reasoning");
    expect(final.output[0]?.summary).toEqual([{ type: "summary_text", text: "summary only" }]);
  });

  it("keeps a non-streaming caller on the JSON path", async () => {
    const app = await makeApp({ script: defaultScript });
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "hi", stream: false },
    });

    expect(response.statusCode).toBe(200);
    expect(response.headers["content-type"]).toContain("application/json");
    expect((response.json() as ResponsePayload).object).toBe("response");
  });
});

describe("POST /v1/responses (media concurrency)", () => {
  let server: http.Server;
  let baseUrl: string;

  beforeAll(async () => {
    server = http.createServer((_request, response) => {
      // Every response is delayed, so resolving N parts serially costs N times
      // the delay while resolving them concurrently costs roughly one delay.
      setTimeout(() => {
        response.writeHead(200, { "content-type": "image/png" });
        response.end(PNG_BUFFER);
      }, MEDIA_DELAY_MS);
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  afterAll(async () => {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });

  it("resolves the media parts of one message concurrently, in declaration order", async () => {
    let captured: InternalRequest | undefined;
    const app = await makeApp({
      config: { allowPrivateMediaUrls: true },
      onRun: (request) => (captured = request),
    });

    const startedAt = Date.now();
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: [
          {
            role: "user",
            content: [
              { type: "input_text", text: "two images" },
              { type: "input_image", image_url: `${baseUrl}/first.png` },
              { type: "input_image", image_url: `${baseUrl}/second.png` },
            ],
          },
        ],
      },
    });
    const elapsed = Date.now() - startedAt;

    expect(response.statusCode).toBe(200);
    const attachments = captured?.messages.at(-1)?.attachments ?? [];
    expect(attachments.map((attachment) => attachment.origin)).toEqual([
      `${baseUrl}/first.png`,
      `${baseUrl}/second.png`,
    ]);
    expect(attachments.every((attachment) => attachment.mime === "image/png")).toBe(true);
    // Serial resolution would need at least two full fixture delays.
    expect(elapsed).toBeLessThan(MEDIA_DELAY_MS * 2 - 10);
  });
});
