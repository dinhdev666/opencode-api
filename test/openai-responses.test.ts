/**
 * Unit tests for the OpenAI Responses API surface (`POST /v1/responses`).
 *
 * The upstream is fully scripted through `createTestContext`, so no live
 * OpenCode server is required.
 */
import http from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from "fastify";
import { registerOpenAiResponsesRoutes } from "../src/adapter/openai/responses.js";
import { requireApiKey } from "../src/auth.js";
import { createRateLimiters } from "../src/http/rateLimit.js";
import type { AppContext, CompletionRunner } from "../src/context.js";
import { ApiError, toApiError, toOpenAiError } from "../src/errors.js";
import { EMPTY_USAGE, type CompletionEvent, type InternalRequest, type Usage } from "../src/types/internal.js";
import { ModelRegistry } from "../src/upstream/models.js";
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
 * inside the completion stream itself. `configure` runs before `ready()` so a
 * test can attach hooks (for example to simulate socket backpressure).
 * `collect` optionally replaces the buffered runner, which lets a test report a
 * collected field the scripted helper does not carry (the per-turn `cost`, P-22).
 */
async function makeApp(
  options: TestContextOptions = {},
  run?: CompletionRunner["run"],
  configure?: (app: FastifyInstance) => void,
  collect?: CompletionRunner["collect"],
): Promise<FastifyInstance> {
  const base = createTestContext(options);
  const ctx: AppContext =
    run === undefined && collect === undefined
      ? base
      : {
          ...base,
          completion: {
            ...base.completion,
            ...(run === undefined ? {} : { run }),
            ...(collect === undefined ? {} : { collect }),
          },
        };
  const app = Fastify({ requestTimeout: 0, connectionTimeout: 0 });

  app.addHook("preHandler", requireApiKey(ctx.config, createRateLimiters(ctx.config)));
  app.setErrorHandler((error: unknown, _request: FastifyRequest, reply: FastifyReply) => {
    const apiError = error instanceof ApiError ? error : toApiError(error, "Internal server error.");
    return reply.status(apiError.status).send(toOpenAiError(apiError));
  });
  configure?.(app);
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
  } | null;
  parallel_tool_calls: boolean;
  tool_choice: string;
  tools: Array<Record<string, unknown>>;
  temperature: number | null;
  top_p: number | null;
  text: { format: { type: string; name?: string; schema?: Record<string, unknown> }; verbosity?: string };
  max_output_tokens: number | null;
  reasoning: { effort: string | null; summary: string | null };
  incomplete_details: { reason: string } | null;
  error: { code: string; message: string } | null;
  instructions: string | null;
  previous_response_id: null;
  store: boolean;
  truncation: string;
  x_opencode: {
    session_id: string;
    agent: string;
    variant: string | null;
    reused_session: boolean;
    native_tool_calls: unknown[];
    interrupted: boolean;
    unapplied?: string[];
    /** Per-turn spend the orchestrator accumulated (P-22). */
    cost?: number;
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
              { type: "input_image", image_url: PNG_DATA_URI, detail: "auto" },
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

  it("echoes text.format on the payload, defaulting to text, on both paths", async () => {
    // P9: every other request field was echoed, but `text` was omitted, so a
    // caller could not tell whether its `text.format` had been read.
    const app = await makeApp();
    const payload = (text?: Record<string, unknown>, stream = false): Record<string, unknown> => ({
      model: "opencode/deepseek-v4.1-flash-free",
      input: "hi",
      stream,
      ...(text !== undefined ? { text } : {}),
    });

    const defaulted = await app.inject({ method: "POST", url: "/v1/responses", headers: AUTH, payload: payload() });
    expect((defaulted.json() as ResponsePayload).text).toEqual({ format: { type: "text" } });

    const jsonObject = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: payload({ format: { type: "json_object" } }),
    });
    expect((jsonObject.json() as ResponsePayload).text).toEqual({ format: { type: "json_object" } });

    const jsonSchema = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: payload({ format: { type: "json_schema", name: "answer", schema: { type: "object" } } }),
    });
    expect((jsonSchema.json() as ResponsePayload).text).toEqual({
      format: {
        type: "json_schema",
        name: "answer",
        schema: { type: "object" },
      },
    });

    const plainText = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: payload({ format: { type: "text" } }),
    });
    expect((plainText.json() as ResponsePayload).text).toEqual({ format: { type: "text" } });

    // The streamed response object carries the same echo.
    const streamed = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: payload({ format: { type: "json_object" } }, true),
    });
    const streamedBody = frames(streamed.payload).at(-1)?.json["response"] as ResponsePayload;
    expect(streamedBody.text).toEqual({ format: { type: "json_object" } });
  });

  it("records service_tier and names it in x_opencode.unapplied", async () => {
    // P9: the field was accepted and neither echoed nor listed, so a caller that
    // asked for a tier had no way to see it was not applied.
    let captured: InternalRequest | undefined;
    const app = await makeApp({ onRun: (request) => (captured = request) });
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "hi", service_tier: "flex" },
    });

    expect(response.statusCode).toBe(200);
    expect(captured?.serviceTier).toBe("flex");
    expect((response.json() as ResponsePayload).x_opencode.unapplied).toEqual(["service_tier"]);
  });

  it("counts the cache buckets inside input_tokens", async () => {
    // P4: `input_tokens` must include `cache.read` / `cache.write`, otherwise
    // `input_tokens_details.cached_tokens` can exceed `input_tokens`.
    const cacheUsage: Usage = {
      ...EMPTY_USAGE,
      inputTokens: 5,
      cacheReadTokens: 100,
      cacheWriteTokens: 7,
      outputTokens: 2,
      totalTokens: 114,
    };
    const app = await makeApp({
      script: (request): CompletionEvent[] => [
        {
          kind: "start",
          sessionId: "ses_cache",
          messageId: "msg_cache",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        },
        { kind: "text_delta", text: "Cached", ordinal: 0 },
        { kind: "usage", usage: cacheUsage },
        { kind: "end", finishReason: "stop", usage: cacheUsage, messageId: "msg_cache" },
      ],
    });

    for (const stream of [false, true]) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/responses",
        headers: AUTH,
        payload: { model: "opencode/deepseek-v4.1-flash-free", input: "hi", stream },
      });
      const body = stream
        ? (frames(response.payload).at(-1)?.json["response"] as ResponsePayload)
        : (response.json() as ResponsePayload);
      expect(body.usage).toEqual({
        input_tokens: 112,
        output_tokens: 2,
        total_tokens: 114,
        input_tokens_details: { cached_tokens: 100 },
        output_tokens_details: { reasoning_tokens: 0 },
      });
      expect(body.usage?.input_tokens_details.cached_tokens).toBeLessThanOrEqual(body.usage?.input_tokens ?? 0);
    }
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

  it("names the missing source on an input_file with neither file_data nor file_url", async () => {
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
            content: [{ type: "input_text", text: "read this" }, { type: "input_file" }],
          },
        ],
      },
    });

    expect(response.statusCode).toBe(400);
    const error = (response.json() as { error: { code: string; param: string } }).error;
    expect(error.code).toBe("invalid_request");
    expect(error.param).toBe("input");
  });

  it("accepts a data URI in file_url instead of handing it to the URL resolver", async () => {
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
              { type: "input_text", text: "read this" },
              { type: "input_file", file_url: "data:application/pdf;base64,JVBERi0=" },
            ],
          },
        ],
      },
    });

    expect(response.statusCode).toBe(200);
    expect(captured?.messages[0]?.attachments?.[0]?.mime).toBe("application/pdf");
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
    // The real API echoes the instructions that were used; the gateway always
    // reported `null` even when the caller sent them.
    expect(body.instructions).toBe("You are terse.");
    expect(captured?.messages).toEqual([
      { role: "system", text: "You are terse." },
      { role: "user", text: "Say hello." },
    ]);
  });

  it("echoes the request instructions on the streamed response object too", async () => {
    const app = await makeApp();
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        instructions: "You are terse.",
        input: "Say hello.",
        stream: true,
      },
    });

    expect(response.statusCode).toBe(200);
    const created = frames(response.payload)[0]?.json["response"] as ResponsePayload;
    const completed = frames(response.payload).at(-1)?.json["response"] as ResponsePayload;
    expect(created.instructions).toBe("You are terse.");
    expect(completed.instructions).toBe("You are terse.");
  });

  it("forwards headers, tools, reasoning effort and echoes the request options", async () => {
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
    // Accepted and recorded; `x_opencode.unapplied` says they were not applied.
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
    expect(body.x_opencode.unapplied).toEqual(["temperature", "top_p", "max_output_tokens"]);
  });

  it("reports x_opencode.unapplied on the streamed response object and omits it when empty", async () => {
    const app = await makeApp();

    const withKnobs = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: "hi",
        temperature: 0.3,
        max_output_tokens: 64,
        seed: 7,
        stream: true,
      },
    });
    expect(withKnobs.statusCode).toBe(200);
    const streamed = frames(withKnobs.payload);
    const created = streamed[0]?.json["response"] as ResponsePayload;
    const completed = streamed.at(-1)?.json["response"] as ResponsePayload;
    expect(created.x_opencode.unapplied).toEqual(["temperature", "seed", "max_output_tokens"]);
    expect(completed.x_opencode.unapplied).toEqual(["temperature", "seed", "max_output_tokens"]);

    const plain = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "hi", stream: true },
    });
    expect(plain.statusCode).toBe(200);
    const plainCreated = frames(plain.payload)[0]?.json["response"] as ResponsePayload;
    expect(plainCreated.x_opencode.unapplied).toBeUndefined();
  });

  it("reports x_opencode.cost on the buffered response (P-22)", async () => {
    // The orchestrator accumulates `session.step.ended.cost`; the scripted
    // collector in `test/helpers/context.ts` does not aggregate it, so the field
    // is attached here to exercise the adapter in isolation. The buffered route
    // runs the event stream through its own collector since B-12.
    const app = await makeApp({
      script: (request: InternalRequest): CompletionEvent[] => [
        ...defaultScript(request).slice(0, -1),
        {
          kind: "end",
          finishReason: "stop",
          usage: { ...EMPTY_USAGE, inputTokens: 12, outputTokens: 4, totalTokens: 16 },
          messageId: "msg_test",
          cost: 0.25,
        },
      ],
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Say hello." },
    });

    expect(response.statusCode).toBe(200);
    expect((response.json() as ResponsePayload).x_opencode.cost).toBe(0.25);

    // A turn that reported no cost adds nothing to the extension.
    const plainApp = await makeApp();
    const plain = await plainApp.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Say hello." },
    });
    expect((plain.json() as ResponsePayload).x_opencode.cost).toBeUndefined();
  });

  it("reports x_opencode.cost on the terminal streamed frame (P-22)", async () => {
    const app = await makeApp({
      script: (request: InternalRequest): CompletionEvent[] => [
        ...defaultScript(request).slice(0, -1),
        {
          kind: "end",
          finishReason: "stop",
          usage: { ...EMPTY_USAGE, inputTokens: 12, outputTokens: 4, totalTokens: 16 },
          messageId: "msg_test",
          cost: 0.25,
        },
      ],
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Say hello.", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const completed = frames(response.payload).at(-1)?.json["response"] as ResponsePayload;
    expect(completed.x_opencode.cost).toBe(0.25);
  });

  it("rejects every field that changes the response shape with 400 unsupported_parameter", async () => {
    const app = await makeApp();
    const rejections: Array<{ field: string; payload: Record<string, unknown>; param: string }> = [
      { field: "logprobs", payload: { logprobs: true }, param: "logprobs" },
      { field: "top_logprobs", payload: { top_logprobs: 3 }, param: "top_logprobs" },
      { field: "modalities", payload: { modalities: ["text", "audio"] }, param: "modalities" },
      { field: "audio", payload: { audio: { voice: "alloy" } }, param: "audio" },
      { field: "prediction", payload: { prediction: { type: "content", content: "x" } }, param: "prediction" },
      { field: "store", payload: { store: true }, param: "store" },
      { field: "web_search_options", payload: { web_search_options: {} }, param: "web_search_options" },
      { field: "functions", payload: { functions: [{ name: "lookup" }] }, param: "functions" },
      { field: "function_call", payload: { function_call: "auto" }, param: "function_call" },
      { field: "tool_choice", payload: { tool_choice: "bogus" }, param: "tool_choice" },
      {
        field: "previous_response_id",
        payload: { previous_response_id: "resp_x" },
        param: "previous_response_id",
      },
      {
        field: "include",
        payload: { include: ["reasoning.encrypted_content"] },
        param: "include",
      },
      {
        field: "input_image.detail",
        payload: {
          input: [
            {
              role: "user",
              content: [
                { type: "input_text", text: "what is this?" },
                { type: "input_image", image_url: PNG_DATA_URI, detail: "low" },
              ],
            },
          ],
        },
        param: "input",
      },
    ];

    for (const { field, payload, param } of rejections) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/responses",
        headers: AUTH,
        payload: { model: "opencode/deepseek-v4.1-flash-free", input: "hi", ...payload },
      });
      expect(response.statusCode, `${field} must be rejected`).toBe(400);
      const body = response.json() as { error: { code: string; param: string | null } };
      expect(body.error.code, `${field} must be unsupported_parameter`).toBe("unsupported_parameter");
      expect(body.error.param, `${field} must name itself`).toBe(param);
    }

    // The stateless pattern's harmless values stay accepted.
    const accepted = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: "hi",
        store: false,
        include: [],
        modalities: ["text"],
        function_call: "none",
        functions: [],
        logprobs: false,
      },
    });
    expect(accepted.statusCode).toBe(200);
  });

  it("rejects previous_response_id with a diagnostic message", async () => {
    const app = await makeApp();
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: "hi",
        previous_response_id: "resp_x",
      },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as { error: { code: string; message: string } };
    expect(body.error.code).toBe("unsupported_parameter");
    expect(body.error.message).toContain("resend the full `input`");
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
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Count forever." },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ResponsePayload;
    expect(body.status).toBe("incomplete");
    expect(body.incomplete_details).toEqual({ reason: "max_output_tokens" });
    expect(body.output_text).toBe("truncated");
    expect(body.max_output_tokens).toBeNull();
    expect(body.output).toHaveLength(1);
    // The message item is incomplete on the buffered path too, matching the
    // streamed `response.output_item.done` shape.
    expect(body.output[0]?.status).toBe("incomplete");
  });

  it("reports a content-filtered turn as an incomplete response", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 3, outputTokens: 2, totalTokens: 5 };
        return [
          { kind: "start", sessionId: "ses_filter", messageId: "msg_filter", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
          { kind: "text_delta", text: "blocked", ordinal: 0 },
          { kind: "end", finishReason: "content_filter", usage, messageId: "msg_filter" },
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
    // A filtered turn is incomplete, not completed: the caller must be able to
    // tell it apart from a full answer.
    expect(body.status).toBe("incomplete");
    expect(body.incomplete_details).toEqual({ reason: "content_filter" });
    expect(body.error).toBeNull();
    expect(body.output_text).toBe("blocked");
    expect(body.output[0]?.status).toBe("incomplete");
  });

  it("reports a cancelled turn as cancelled, not completed", async () => {
    // A cancelled turn used to answer `status: "completed"`, so a truncated
    // answer was indistinguishable from a finished one.
    const app = await makeApp({
      script: (request): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 3, outputTokens: 1, totalTokens: 4 };
        return [
          { kind: "start", sessionId: "ses_cancel", messageId: "msg_cancel", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
          { kind: "text_delta", text: "partial", ordinal: 0 },
          { kind: "end", finishReason: "cancelled", usage, messageId: "msg_cancel" },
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
    expect(body.status).toBe("cancelled");
    expect(body.incomplete_details).toBeNull();
    expect(body.error).toBeNull();
    expect(body.x_opencode.interrupted).toBe(true);
    expect(body.output[0]?.status).toBe("incomplete");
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
    expect(reasoning?.status).toBe("completed");
    expect(body.output[1]?.type).toBe("message");
    expect(body.usage?.output_tokens_details.reasoning_tokens).toBe(6);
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
        // Declared in the schema but missing from `NULL_MEANS_UNSET_FIELDS`, so
        // an SDK that serialises an untouched option as `null` was answered a
        // raw zod 400 while every sibling above was accepted.
        max_tool_calls: null,
        prompt_cache_key: null,
        safety_identifier: null,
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
    expect((bufferedBody.usage?.input_tokens ?? 0) + (bufferedBody.usage?.output_tokens ?? 0)).toBe(
      bufferedBody.usage?.total_tokens,
    );

    const streamed = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { ...payload, stream: true },
    });
    expect(streamed.statusCode).toBe(200);
    const streamedBody = frames(streamed.payload).at(-1)?.json["response"] as ResponsePayload;
    expect(streamedBody.usage).toMatchObject({ input_tokens: 10, output_tokens: 8, total_tokens: 18 });
    expect(streamedBody.usage?.output_tokens_details.reasoning_tokens).toBe(3);
    expect((streamedBody.usage?.input_tokens ?? 0) + (streamedBody.usage?.output_tokens ?? 0)).toBe(
      streamedBody.usage?.total_tokens,
    );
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
    // The message names the item and the field, and `param` is the same path: a
    // union member used to collapse every per-item issue into `param: "input"`,
    // which identified neither.
    expect(body.error.param).toBe("input.0.type");
    expect((body.error as { message?: string }).message).toMatch(/input\.0/);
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
      // The reasoning item must be announced before its summary part: the old
      // stream opened index 1 and closed index 0, leaving a hole.
      "response.output_item.added",
      "response.reasoning_summary_part.added",
      "response.reasoning_summary_text.delta",
      // The summary closes once the turn's reasoning is final, not on each
      // step-level `reasoning_end` (which upstream emits per step with a
      // snapshot of that step alone).
      "response.output_item.added",
      "response.content_part.added",
      "response.output_text.delta",
      "response.output_text.delta",
      "response.reasoning_summary_text.done",
      "response.reasoning_summary_part.done",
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

    // Every index that receives content was announced by an `.added` frame
    // first, and the reasoning item is the first one at index 0.
    const addedIndexes: number[] = [];
    const announced = new Set<number>();
    for (const frame of parsed) {
      const type = frame.json["type"];
      const index = frame.json["output_index"];
      if (type === "response.output_item.added") {
        addedIndexes.push(index as number);
        announced.add(index as number);
        continue;
      }
      if (typeof index === "number") {
        expect(announced.has(index), `output_index ${index} was used before it was added`).toBe(true);
      }
    }
    expect(addedIndexes[0]).toBe(0);
    const firstAdded = parsed.find((frame) => frame.json["type"] === "response.output_item.added");
    expect((firstAdded?.json["item"] as ResponseItem | undefined)?.type).toBe("reasoning");
    expect((firstAdded?.json["item"] as ResponseItem | undefined)?.status).toBe("in_progress");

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
    expect(completed.usage?.output_tokens_details.reasoning_tokens).toBe(2);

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
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Go.", stream: true },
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
    expect(final.output[0]?.status).toBe("incomplete");
  });

  it("emits response.incomplete with reason content_filter for a filtered streamed turn", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 2, outputTokens: 3, totalTokens: 5 };
        return [
          { kind: "start", sessionId: "ses_filter_stream", messageId: "msg_filter_stream", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
          { kind: "text_delta", text: "blocked", ordinal: 0 },
          { kind: "end", finishReason: "content_filter", usage, messageId: "msg_filter_stream" },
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
    const types = parsed.map((frame) => frame.json["type"]);
    expect(types).toContain("response.incomplete");
    expect(types).not.toContain("response.completed");
    expect(types).not.toContain("response.failed");

    const final = parsed.at(-1)?.json["response"] as ResponsePayload;
    expect(final.status).toBe("incomplete");
    expect(final.incomplete_details).toEqual({ reason: "content_filter" });
    expect(final.output_text).toBe("blocked");
    expect(final.output[0]?.status).toBe("incomplete");
  });

  it("closes a cancelled streamed turn as incomplete with status cancelled", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 2, outputTokens: 1, totalTokens: 3 };
        return [
          { kind: "start", sessionId: "ses_cancel_stream", messageId: "msg_cancel_stream", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
          { kind: "text_delta", text: "partial", ordinal: 0 },
          { kind: "end", finishReason: "cancelled", usage, messageId: "msg_cancel_stream" },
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
    const types = parsed.map((frame) => frame.json["type"]);
    // There is no `response.cancelled` event, so the turn closes as incomplete.
    expect(types).toContain("response.incomplete");
    expect(types).not.toContain("response.completed");

    const final = parsed.at(-1)?.json["response"] as ResponsePayload;
    expect(final.status).toBe("cancelled");
    expect(final.x_opencode.interrupted).toBe(true);
    expect(final.output[0]?.status).toBe("incomplete");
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

    // The terminal `response.failed` frame precedes the flat legacy `error`
    // frame, matching docs/API.md §2: a client that stops at the first `error`
    // frame must still have seen the terminal response object.
    const types = parsed.map((frame) => frame.json["type"]);
    expect(types).toEqual(["response.created", "response.in_progress", "response.failed", "error"]);
    expect(parsed.map((frame) => frame.json["sequence_number"])).toEqual(parsed.map((_, index) => index));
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
    const terminal = parsed.find((frame) => frame.event === "response.failed");
    expect(terminal?.json["type"]).toBe("response.failed");
    const body = terminal?.json["response"] as ResponsePayload;
    expect(body.status).toBe("failed");
    expect(body.error).toEqual({
      code: "upstream_error",
      message: "The upstream completion ended with an error.",
    });
    expect(body.output_text).toBe("partial");
    // The flat `error` frame is kept next to the spec-shaped terminal event, but
    // it must follow it (`docs/API.md` §2).
    const failedAt = parsed.findIndex((frame) => frame.event === "response.failed");
    const errorAt = parsed.findIndex((frame) => frame.event === "error");
    expect(failedAt).toBeGreaterThan(-1);
    expect(errorAt).toBeGreaterThan(failedAt);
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
    // `response.failed` is the terminal response event; the flat `error` frame
    // follows it (`docs/API.md` §2).
    expect(parsed.map((frame) => frame.event).slice(-2)).toEqual(["response.failed", "error"]);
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
    expect(parsed.map((frame) => frame.event).slice(-2)).toEqual(["response.failed", "error"]);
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

  it("keeps created_at constant across every frame and the buffered body", async () => {
    const BASE_MS = 1_700_000_000_000;
    const now = vi.spyOn(Date, "now").mockReturnValue(BASE_MS);
    try {
      const usage = { ...EMPTY_USAGE, inputTokens: 1, outputTokens: 1, totalTokens: 2 };
      const streamApp = await makeApp({}, async function* (request: InternalRequest): AsyncGenerator<CompletionEvent> {
        yield {
          kind: "start",
          sessionId: "ses_clock",
          messageId: "msg_clock",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        };
        // Cross a second boundary in the middle of the turn.
        now.mockReturnValue(BASE_MS + 5_000);
        yield { kind: "text_delta", text: "Hello", ordinal: 0 };
        yield { kind: "end", finishReason: "stop", usage, messageId: "msg_clock" };
      });

      const streamed = await streamApp.inject({
        method: "POST",
        url: "/v1/responses",
        headers: AUTH,
        payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Hi.", stream: true },
      });
      expect(streamed.statusCode).toBe(200);
      const createdAts = frames(streamed.payload)
        .filter((frame) => frame.json["response"] !== undefined)
        .map((frame) => (frame.json["response"] as ResponsePayload).created_at);
      expect(createdAts.length).toBeGreaterThan(2);
      expect(new Set(createdAts).size).toBe(1);
      expect(createdAts[0]).toBe(BASE_MS / 1000);

      // The buffered body is built from the response that was created at the
      // start of the request, not at the moment the turn happened to finish.
      now.mockReturnValue(BASE_MS);
      const bufferedApp = await makeApp({
        script: async (request): Promise<CompletionEvent[]> => {
          now.mockReturnValue(BASE_MS + 9_000);
          return [
            { kind: "start", sessionId: "ses_clock_b", messageId: "msg_clock_b", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
            { kind: "text_delta", text: "Hello", ordinal: 0 },
            { kind: "end", finishReason: "stop", usage, messageId: "msg_clock_b" },
          ];
        },
      });
      const buffered = await bufferedApp.inject({
        method: "POST",
        url: "/v1/responses",
        headers: AUTH,
        payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Hi." },
      });
      expect(buffered.statusCode).toBe(200);
      expect((buffered.json() as ResponsePayload).created_at).toBe(BASE_MS / 1000);
    } finally {
      now.mockRestore();
    }
  });

  it("reports the same created_at whether the turn is streamed or buffered", async () => {
    // `created_at` is a property of the response, so the two ways of reading the
    // same response must agree. The route captures the instant before model
    // resolution; the turn runs afterwards. The streamed path used to stamp its
    // own `unixSeconds()` when the stream opened — after model resolution, session
    // creation and every attachment download — and so answered a later creation
    // time than the buffered body did for the same request.
    const BASE_MS = 1_700_000_000_000;
    const TURN_MS = 30_000;
    const now = vi.spyOn(Date, "now").mockReturnValue(BASE_MS);
    // Captured before spying: calling through `ModelRegistry.prototype` inside the
    // mock would recurse into the spy.
    const realResolve = ModelRegistry.prototype.resolve;
    const resolve = vi
      .spyOn(ModelRegistry.prototype, "resolve")
      .mockImplementation(async function (this: ModelRegistry, model: string) {
        const resolved = await realResolve.call(this, model);
        // Model resolution is the first thing the route does after capturing
        // `created_at`, so this lands the jump at the start of the turn on both
        // paths — the window whose length used to leak into the streamed value.
        now.mockReturnValue(BASE_MS + TURN_MS);
        return resolved;
      });

    try {
      const bufferedApp = await makeApp();
      const buffered = await bufferedApp.inject({
        method: "POST",
        url: "/v1/responses",
        headers: AUTH,
        payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Hi." },
      });
      expect(buffered.statusCode).toBe(200);
      const bufferedCreatedAt = (buffered.json() as ResponsePayload).created_at;

      // Rewind: the buffered turn advanced the clock, and the next request has to
      // start from the same base for the two paths to be comparable.
      now.mockReturnValue(BASE_MS);

      const usage = { ...EMPTY_USAGE, inputTokens: 1, outputTokens: 1, totalTokens: 2 };
      const streamApp = await makeApp({}, async function* (request: InternalRequest): AsyncGenerator<CompletionEvent> {
        yield {
          kind: "start",
          sessionId: "ses_parity_s",
          messageId: "msg_parity_s",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        };
        yield { kind: "text_delta", text: "Hello", ordinal: 0 };
        yield { kind: "end", finishReason: "stop", usage, messageId: "msg_parity_s" };
      });
      const streamed = await streamApp.inject({
        method: "POST",
        url: "/v1/responses",
        headers: AUTH,
        payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Hi.", stream: true },
      });
      expect(streamed.statusCode).toBe(200);
      const final = frames(streamed.payload).at(-1)?.json["response"] as ResponsePayload;

      // The response was created before the turn ran, on both paths.
      expect(bufferedCreatedAt).toBe(BASE_MS / 1000);
      expect(final.created_at).toBe(bufferedCreatedAt);
    } finally {
      resolve.mockRestore();
      now.mockRestore();
    }
  });

  it("reports null usage when a streamed turn fails before any usage event", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => [
        { kind: "start", sessionId: "ses_no_usage", messageId: "msg_no_usage", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
        { kind: "text_delta", text: "partial", ordinal: 0 },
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
    const terminal = frames(response.payload).find((frame) => frame.event === "response.failed");
    const body = terminal?.json["response"] as ResponsePayload;
    expect(body.status).toBe("failed");
    // A fabricated all-zero usage asserted a cost for a turn that failed before
    // the gateway saw any token accounting.
    expect(body.usage).toBeNull();
  });

  it("delivers a text_end-only turn through the delta channel", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 2, outputTokens: 3, totalTokens: 5 };
        return [
          { kind: "start", sessionId: "ses_text_end", messageId: "msg_text_end", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
          // No `text_delta` at all: the provider sent the consolidated text.
          { kind: "text_end", text: "all at once", ordinal: 0 },
          { kind: "end", finishReason: "stop", usage, messageId: "msg_text_end" },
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
    const types = parsed.map((frame) => frame.json["type"]);
    expect(types).toContain("response.output_item.added");
    expect(types).toContain("response.content_part.added");
    expect(types).toContain("response.output_text.done");
    // A `text_end`-only turn used to emit no delta at all, so a client that
    // accumulates `response.output_text.delta` (the documented path, and what
    // `openai-node`'s `ResponseStream` uses) rendered an empty answer.
    const deltas = parsed.filter((frame) => frame.json["type"] === "response.output_text.delta");
    expect(deltas.map((frame) => frame.json["delta"])).toEqual(["all at once"]);

    const final = parsed.at(-1)?.json["response"] as ResponsePayload;
    expect(final.output_text).toBe("all at once");
    expect(final.output).toHaveLength(1);
    expect(final.output[0]?.type).toBe("message");
    expect(final.output[0]?.content?.[0]?.text).toBe("all at once");
  });

  it("emits the unseen suffix when a consolidated text_end is adopted", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 2, outputTokens: 9, totalTokens: 11 };
        return [
          { kind: "start", sessionId: "ses_suffix", messageId: "msg_suffix", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
          { kind: "text_delta", text: "Hello", ordinal: 0 },
          // The provider's consolidated snapshot is longer than the deltas.
          { kind: "text_end", text: "Hello, the whole answer!", ordinal: 0 },
          { kind: "end", finishReason: "stop", usage, messageId: "msg_suffix" },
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
    const deltas = parsed.filter((frame) => frame.json["type"] === "response.output_text.delta");
    expect(deltas.map((frame) => frame.json["delta"])).toEqual(["Hello", ", the whole answer!"]);
    // The client-accumulated deltas must equal the terminal payload.
    const accumulated = deltas.map((frame) => String(frame.json["delta"])).join("");
    expect(accumulated).toBe("Hello, the whole answer!");
    expect((parsed.at(-1)?.json["response"] as ResponsePayload).output_text).toBe(accumulated);
  });

  it("emits the unseen suffix when a consolidated reasoning_end is adopted", async () => {
    const app = await makeApp({
      script: (): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 4, outputTokens: 3, reasoningTokens: 6, totalTokens: 13 };
        return [
          { kind: "start", sessionId: "ses_r_suffix", messageId: "msg_r_suffix", model: "opencode/deepseek-v4.1-flash-free", agent: "build", reusedSession: false, reasoningEnabled: true },
          { kind: "reasoning_delta", text: "first step", ordinal: 0 },
          { kind: "reasoning_end", text: "first step and a second one", ordinal: 0 },
          { kind: "text_delta", text: "Done.", ordinal: 0 },
          { kind: "end", finishReason: "stop", usage, messageId: "msg_r_suffix" },
        ];
      },
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Think.", stream: true, reasoning: { effort: "high" } },
    });

    expect(response.statusCode).toBe(200);
    const parsed = frames(response.payload);
    const deltas = parsed.filter((frame) => frame.json["type"] === "response.reasoning_summary_text.delta");
    expect(deltas.map((frame) => frame.json["delta"])).toEqual(["first step", " and a second one"]);
    const accumulated = deltas.map((frame) => String(frame.json["delta"])).join("");
    expect(accumulated).toBe("first step and a second one");

    const final = parsed.at(-1)?.json["response"] as ResponsePayload;
    expect(final.output.find((item) => item.type === "reasoning")?.summary).toEqual([
      { type: "summary_text", text: accumulated },
    ]);
  });

  it("emits the whole summary when a reasoning summary arrives without deltas", async () => {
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
    const parsed = frames(response.payload);
    const deltas = parsed.filter((frame) => frame.json["type"] === "response.reasoning_summary_text.delta");
    expect(deltas.map((frame) => frame.json["delta"])).toEqual(["summary only"]);
    const final = parsed.at(-1)?.json["response"] as ResponsePayload;
    expect(final.output.find((item) => item.type === "reasoning")?.summary).toEqual([
      { type: "summary_text", text: "summary only" },
    ]);
  });

  it("streams 5000 deltas and joins the text once", async () => {
    const pieces = Array.from({ length: 5_000 }, (_, index) => `chunk-${index};`);
    const app = await makeApp({
      script: (request): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 1, outputTokens: pieces.length, totalTokens: pieces.length + 1 };
        const events: CompletionEvent[] = [
          { kind: "start", sessionId: "ses_many", messageId: "msg_many", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
          ...pieces.map((text): CompletionEvent => ({ kind: "text_delta", text, ordinal: 0 })),
          { kind: "end", finishReason: "stop", usage, messageId: "msg_many" },
        ];
        return events;
      },
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Go.", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const expected = pieces.join("");
    const final = frames(response.payload).at(-1)?.json["response"] as ResponsePayload;
    expect(final.output_text).toBe(expected);
    expect(final.output[0]?.content?.[0]?.text).toBe(expected);
    expect(frames(response.payload).filter((frame) => frame.json["type"] === "response.output_text.delta")).toHaveLength(
      pieces.length,
    );
  });

  it("reuses the announced output_index when the text item is opened first", async () => {
    // A text-then-reasoning turn: the message item is announced first, so it owns
    // index 0 and the reasoning item that follows owns index 1. The old code
    // pinned reasoning to index 0 while the message index was recomputed at emit
    // time, so both `.added` frames claimed index 0, the later frames reported the
    // wrong index, and the terminal `output[]` came back reasoning-first.
    const app = await makeApp({
      script: (): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 4, outputTokens: 6, reasoningTokens: 5, totalTokens: 15 };
        return [
          { kind: "start", sessionId: "ses_order", messageId: "msg_order", model: "opencode/deepseek-v4.1-flash-free", agent: "build", reusedSession: false, reasoningEnabled: true },
          { kind: "text_delta", text: "Answer first.", ordinal: 0 },
          { kind: "reasoning_delta", text: "thinking", ordinal: 0 },
          { kind: "reasoning_delta", text: " harder", ordinal: 0 },
          { kind: "reasoning_end", text: "thinking harder", ordinal: 0 },
          { kind: "end", finishReason: "stop", usage, messageId: "msg_order" },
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
        stream: true,
        reasoning: { effort: "high" },
      },
    });

    expect(response.statusCode).toBe(200);
    const parsed = frames(response.payload);

    const addedByItem = new Map<string, { index: number; id: string }>();
    for (const frame of parsed) {
      if (frame.json["type"] !== "response.output_item.added") continue;
      const item = frame.json["item"] as ResponseItem;
      const index = frame.json["output_index"] as number;
      expect(addedByItem.has(item.type), `item type '${item.type}' was announced twice`).toBe(false);
      addedByItem.set(item.type, { index, id: item.id });
    }
    expect(addedByItem.get("message")?.index).toBe(0);
    expect(addedByItem.get("reasoning")?.index).toBe(1);

    // Every later frame for an item reuses the index its announcement recorded.
    const messageFrames = parsed.filter((frame) => frame.json["item_id"] === addedByItem.get("message")?.id);
    expect(messageFrames.length).toBeGreaterThan(1);
    expect(messageFrames.every((frame) => frame.json["output_index"] === 0)).toBe(true);

    const reasoningFrames = parsed.filter(
      (frame) =>
        frame.json["type"] === "response.reasoning_summary_text.delta" ||
        frame.json["type"] === "response.reasoning_summary_text.done",
    );
    expect(reasoningFrames.length).toBeGreaterThan(1);
    expect(reasoningFrames.every((frame) => frame.json["output_index"] === 1)).toBe(true);

    const final = parsed.at(-1)?.json["response"] as ResponsePayload;
    // Announcement order, not the fixed reasoning/text/calls order the old
    // terminal payload used, and the same full text the frames streamed.
    expect(final.output.map((item) => item.type)).toEqual(["message", "reasoning"]);
    expect(final.output[0]?.content?.[0]?.text).toBe("Answer first.");
    expect(final.output[1]?.summary).toEqual([{ type: "summary_text", text: "thinking harder" }]);
    expect(final.output_text).toBe("Answer first.");

    // The closing frames follow the same order as the terminal `output[]`. They
    // used to be emitted in the fixed reasoning/message block order, so a client
    // that assembled items from `response.output_item.done` got the reverse of a
    // client that read `response.completed.response.output`.
    const doneIndexes = parsed
      .filter((frame) => frame.json["type"] === "response.output_item.done")
      .map((frame) => frame.json["output_index"]);
    expect(doneIndexes).toEqual([0, 1]);
    const doneIds = parsed
      .filter((frame) => frame.json["type"] === "response.output_item.done")
      .map((frame) => (frame.json["item"] as ResponseItem).id);
    expect(doneIds).toEqual(final.output.map((item) => item.id));
  });

  it("adopts a step-level reasoning_end only when it is longer than the streamed deltas", async () => {
    // A multi-step turn snapshots its reasoning per step. The short snapshot must
    // not overwrite the longer text already streamed, and each summary_index must
    // be closed exactly once.
    const app = await makeApp({
      script: (): CompletionEvent[] => {
        const usage = { ...EMPTY_USAGE, inputTokens: 4, outputTokens: 6, reasoningTokens: 9, totalTokens: 19 };
        return [
          { kind: "start", sessionId: "ses_multi", messageId: "msg_multi", model: "opencode/deepseek-v4.1-flash-free", agent: "build", reusedSession: false, reasoningEnabled: true },
          { kind: "reasoning_delta", text: "first step ", ordinal: 0 },
          { kind: "reasoning_end", text: "first step", ordinal: 0 },
          { kind: "reasoning_delta", text: "second step", ordinal: 1 },
          { kind: "reasoning_end", text: "second step", ordinal: 1 },
          { kind: "text_delta", text: "Done.", ordinal: 0 },
          { kind: "end", finishReason: "stop", usage, messageId: "msg_multi" },
        ];
      },
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: "Think in two steps.",
        stream: true,
        reasoning: { effort: "high" },
      },
    });

    expect(response.statusCode).toBe(200);
    const parsed = frames(response.payload);
    const summaryDone = parsed.filter((frame) => frame.json["type"] === "response.reasoning_summary_text.done");
    // One `.done` per `summary_index`: the first `reasoning_end` carried a
    // truncated snapshot (`"first step"`, 10 chars, vs 11 streamed) and the old
    // code still emitted a second `.done` for it.
    expect(summaryDone).toHaveLength(1);
    expect(summaryDone[0]?.json["summary_index"]).toBe(0);
    // The concatenated deltas survive: the step snapshot never truncates them.
    expect(summaryDone[0]?.json["text"]).toBe("first step second step");

    const final = parsed.at(-1)?.json["response"] as ResponsePayload;
    expect(final.output.find((item) => item.type === "reasoning")?.summary).toEqual([
      { type: "summary_text", text: "first step second step" },
    ]);
    expect(final.output_text).toBe("Done.");
  });

  it("awaits writer drain under backpressure and still closes the stream", async () => {
    // Force the first `raw.write()` to report a full socket buffer, then emit
    // `drain` asynchronously. The loop only resumes producing after it has
    // awaited `writer.drain()`, so frames written after the real drain event
    // prove the backpressure wait is wired in; without it every frame would be
    // written synchronously before the timer fires.
    let drainedAt = 0;
    let writesAfterDrain = 0;
    let ended = false;
    const app = await makeApp({}, undefined, (application) => {
      application.addHook("preHandler", async (_request, reply) => {
        const raw = reply.raw;
        const originalWrite = raw.write.bind(raw);
        let backpressured = false;
        raw.write = ((chunk: string, ...rest: unknown[]) => {
          const result = (originalWrite as (chunk: string, ...args: unknown[]) => boolean)(chunk, ...rest);
          if (!backpressured) {
            // The chunk is buffered (as a real backpressured write would be) but
            // the buffer is reported full until the socket drains.
            backpressured = true;
            setTimeout(() => {
              drainedAt = Date.now();
              raw.emit("drain");
            }, 10);
            return false;
          }
          if (drainedAt > 0) writesAfterDrain += 1;
          return result;
        }) as typeof raw.write;
        const originalEnd = raw.end.bind(raw);
        raw.end = ((...args: unknown[]) => {
          ended = true;
          return (originalEnd as (...inner: unknown[]) => unknown)(...args);
        }) as typeof raw.end;
      });
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "Go.", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const parsed = frames(response.payload);
    expect(parsed.at(-1)?.event).toBe("response.completed");
    expect(parsed.map((frame) => frame.json.sequence_number)).toEqual(parsed.map((_, index) => index));
    expect(drainedAt).toBeGreaterThan(0);
    expect(writesAfterDrain).toBeGreaterThan(0);
    // `SseWriter.close()` ends the response; the stream must not stay open.
    expect(ended).toBe(true);
  });
});

describe("POST /v1/responses (media concurrency)", () => {
  let server: http.Server;
  let baseUrl: string;
  /**
   * What the fixture saw while it answered.
   *
   * The overlap is asserted on this counter rather than on elapsed wall-clock
   * time: a shared CI runner adds tens of milliseconds to a whole request, so a
   * margin below that cannot tell concurrent resolution from serial (the
   * equivalent assertion flaked on the Windows CI job). A serial resolver never
   * exceeds one in-flight request; the delay only exists to keep two overlapping
   * downloads open at the same time.
   */
  const observed = { maxConcurrent: 0, requests: [] as string[] };

  beforeAll(async () => {
    let inFlight = 0;
    server = http.createServer((request, response) => {
      inFlight += 1;
      observed.maxConcurrent = Math.max(observed.maxConcurrent, inFlight);
      observed.requests.push(request.url ?? "");
      response.once("close", () => {
        inFlight -= 1;
      });
      setTimeout(() => {
        response.writeHead(200, { "content-type": "image/png" });
        response.end(PNG_BUFFER);
      }, MEDIA_DELAY_MS);
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  beforeEach(() => {
    observed.maxConcurrent = 0;
    observed.requests.length = 0;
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

    expect(response.statusCode).toBe(200);
    const attachments = captured?.messages.at(-1)?.attachments ?? [];
    // `Attachment.origin` stores `host + pathname` only (P16).
    const mediaHost = new URL(baseUrl).host;
    expect(attachments.map((attachment) => attachment.origin)).toEqual([
      `${mediaHost}/first.png`,
      `${mediaHost}/second.png`,
    ]);
    expect(attachments.every((attachment) => attachment.mime === "image/png")).toBe(true);
    // Both downloads were open at once, in declaration order.
    expect(observed.maxConcurrent).toBe(2);
    expect(observed.requests).toEqual(["/first.png", "/second.png"]);
  });

  it("downloads the media of different input items through one request pool", async () => {
    let captured: InternalRequest | undefined;
    const app = await makeApp({
      config: { allowPrivateMediaUrls: true },
      onRun: (request) => (captured = request),
    });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: [
          { role: "user", content: [{ type: "input_image", image_url: `${baseUrl}/first.png` }] },
          { role: "assistant", content: "ok" },
          { role: "user", content: [{ type: "input_image", image_url: `${baseUrl}/second.png` }] },
        ],
      },
    });

    expect(response.statusCode).toBe(200);
    const attachments = captured?.messages.flatMap((message) => message.attachments ?? []) ?? [];
    // `Attachment.origin` stores `host + pathname` only (P16).
    const mediaHost = new URL(baseUrl).host;
    expect(attachments.map((attachment) => attachment.origin)).toEqual([
      `${mediaHost}/first.png`,
      `${mediaHost}/second.png`,
    ]);
    // One pool per request: resolving item by item would serialise the two
    // downloads, so the fixture would never see them at the same time.
    expect(observed.maxConcurrent).toBe(2);
    expect([...observed.requests].sort()).toEqual(["/first.png", "/second.png"]);
  });
});

describe("POST /v1/responses (function_call_output media)", () => {
  it("attaches the media of a function_call_output to a synthetic user turn", async () => {
    let captured: InternalRequest | undefined;
    const app = await makeApp({ onRun: (request) => (captured = request) });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: [
          { type: "function_call", call_id: "call_1", name: "screenshot", arguments: "{}" },
          {
            type: "function_call_output",
            call_id: "call_1",
            output: [
              { type: "input_text", text: "the screenshot" },
              { type: "input_image", image_url: PNG_DATA_URI },
              { type: "input_file", file_data: "data:application/pdf;base64,JVBERi0=", filename: "report.pdf" },
            ],
          },
          { role: "user", content: "What does it show?" },
        ],
      },
    });

    expect(response.statusCode).toBe(200);
    expect(captured?.messages.map((message) => message.role)).toEqual(["assistant", "tool", "user", "user"]);

    const tool = captured?.messages[1];
    expect(tool?.role).toBe("tool");
    // The tool message keeps the placeholder; the bytes ride on the user turn.
    expect(tool?.text).toBe("the screenshot\n[image: image/png]\n[document: application/pdf]");
    expect(tool?.toolCallId).toBe("call_1");

    const mediaTurn = captured?.messages[2];
    expect(mediaTurn?.role).toBe("user");
    expect(mediaTurn?.attachments?.map((attachment) => attachment.kind)).toEqual(["image", "document"]);
    expect(mediaTurn?.attachments?.[0]?.data).toBe(PNG_BASE64);
    expect(mediaTurn?.attachments?.[1]?.mime).toBe("application/pdf");
    // The caller's own turn keeps its place and its text.
    expect(captured?.messages[3]).toEqual({ role: "user", text: "What does it show?" });
  });

  it("keeps a text-only function_call_output in the tool message", async () => {
    let captured: InternalRequest | undefined;
    const app = await makeApp({ onRun: (request) => (captured = request) });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: [
          { type: "function_call", call_id: "call_1", name: "lookup", arguments: "{}" },
          {
            type: "function_call_output",
            call_id: "call_1",
            output: [
              { type: "input_text", text: "line one" },
              { type: "output_text", text: "line two" },
            ],
          },
        ],
      },
    });

    expect(response.statusCode).toBe(200);
    expect(captured?.messages).toEqual([
      { role: "assistant", text: "", toolCalls: [{ id: "call_1", name: "lookup", arguments: "{}" }] },
      { role: "tool", text: "line one\nline two", toolCallId: "call_1" },
    ]);
  });
});

describe("POST /v1/responses (input validation)", () => {
  it("rejects an empty input array with 400", async () => {
    const app = await makeApp();

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: [] },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as { error: { code: string; param: string | null } };
    expect(body.error.code).toBe("invalid_request");
    expect(body.error.param).toBe("input");
  });

  it("rejects an empty input string with 400", async () => {
    // The array form was already rejected; the string form used to prompt the
    // upstream with an empty turn and answer 200.
    const app = await makeApp();

    for (const input of ["", "   "]) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/responses",
        headers: AUTH,
        payload: { model: "opencode/deepseek-v4.1-flash-free", input },
      });

      expect(response.statusCode, JSON.stringify(input)).toBe(400);
      const body = response.json() as { error: { code: string; param: string | null } };
      expect(body.error.code).toBe("invalid_request");
      expect(body.error.param).toBe("input");
    }
  });

  it("rejects a tool_choice it cannot honour instead of echoing it", async () => {
    const app = await makeApp();

    for (const tool_choice of ["bogus", { type: "allowed_tools", mode: "auto", tools: [] }]) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/responses",
        headers: AUTH,
        payload: {
          model: "opencode/deepseek-v4.1-flash-free",
          input: "Use the tool.",
          tools: [{ type: "function", name: "lookup" }],
          tool_choice,
        },
      });
      expect(response.statusCode, `${JSON.stringify(tool_choice)} must be rejected`).toBe(400);
      const body = response.json() as { error: { code: string; param: string | null } };
      expect(body.error.code).toBe("unsupported_parameter");
      expect(body.error.param).toBe("tool_choice");
    }
  });

  it("accepts and echoes the four tool_choice forms it can honour", async () => {
    const captured: InternalRequest[] = [];
    const app = await makeApp({ onRun: (request) => captured.push(request) });
    const send = async (tool_choice: unknown): Promise<ResponsePayload> => {
      const response = await app.inject({
        method: "POST",
        url: "/v1/responses",
        headers: AUTH,
        payload: {
          model: "opencode/deepseek-v4.1-flash-free",
          input: "Use the tool.",
          tools: [{ type: "function", name: "lookup" }],
          tool_choice,
        },
      });
      expect(response.statusCode).toBe(200);
      return response.json() as ResponsePayload;
    };

    expect((await send("auto")).tool_choice).toBe("auto");
    expect((await send(undefined)).tool_choice).toBe("auto");
    expect((await send("none")).tool_choice).toBe("none");
    expect((await send("required")).tool_choice).toBe("required");
    expect((await send({ type: "function", name: "lookup" })).tool_choice).toBe("function:lookup");
    expect((await send({ type: "function", function: { name: "lookup" } })).tool_choice).toBe("function:lookup");

    expect(captured.map((request) => request.toolChoice)).toEqual([
      "auto",
      undefined,
      "none",
      "required",
      { name: "lookup" },
      { name: "lookup" },
    ]);
  });

  it("rejects an empty model with 400 instead of resolving it and answering 404", async () => {
    // P9: `model: ""` used to pass `z.string()` and reach `ModelRegistry.resolve()`,
    // which reported `404 model_not_found`. It is a malformed body, not an
    // unknown model, and the chat surface already answered 400.
    const app = await makeApp();
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "", input: "hi" },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as { error: { code: string; param: string | null } };
    expect(body.error.code).toBe("invalid_request");
    expect(body.error.param).toBe("model");
  });

  it("rejects media content parts on a non-user input message", async () => {
    // P5: only a `user` message and `function_call_output` may carry media; the
    // other roles used to keep it, pay the download and lose it.
    const app = await makeApp({ config: { allowPrivateMediaUrls: true } });
    for (const role of ["assistant", "system", "developer"] as const) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/responses",
        headers: AUTH,
        payload: {
          model: "opencode/deepseek-v4.1-flash-free",
          input: [
            { role: "user", content: "look" },
            { role, content: [{ type: "input_image", image_url: PNG_DATA_URI }] },
          ],
        },
      });
      expect(response.statusCode, `${role} must be rejected`).toBe(400);
      const body = response.json() as { error: { code: string; param: string | null } };
      expect(body.error.code, `${role} must be invalid_request`).toBe("invalid_request");
      expect(body.error.param, `${role} must name the input field`).toBe("input");
    }

    // The same part on a `user` message is still resolved into an attachment.
    let captured: InternalRequest | undefined;
    const acceptedApp = await makeApp({ config: { allowPrivateMediaUrls: true }, onRun: (request) => (captured = request) });
    const accepted = await acceptedApp.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: [{ role: "user", content: [{ type: "input_image", image_url: PNG_DATA_URI }] }],
      },
    });
    expect(accepted.statusCode).toBe(200);
    expect(captured?.messages.at(-1)?.attachments).toHaveLength(1);
  });

  it("rejects text.format.strict: true instead of silently dropping it", async () => {
    // P7, same policy as the chat `response_format.json_schema.strict`.
    const app = await makeApp();
    const rejected = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        input: "hi",
        text: { format: { type: "json_schema", name: "answer", schema: { type: "object" }, strict: true } },
      },
    });

    expect(rejected.statusCode).toBe(400);
    const error = (rejected.json() as { error: { code: string; param: string | null } }).error;
    expect(error.code).toBe("unsupported_parameter");
    expect(error.param).toBe("text.format.strict");
  });

  it("rejects an unmapped reasoning.effort instead of coercing it to medium", async () => {
    // P8: the value used to reach the orchestrator and be bucketed to `medium`.
    const app = await makeApp();
    const rejected = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "hi", reasoning: { effort: "banana" } },
    });

    expect(rejected.statusCode).toBe(400);
    const error = (rejected.json() as { error: { code: string; param: string | null } }).error;
    expect(error.code).toBe("invalid_request");
    // The error names the field the caller actually sent, not the legacy alias.
    expect(error.param).toBe("reasoning.effort");

    const accepted = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/deepseek-v4.1-flash-free", input: "hi", reasoning: { effort: "x-high" } },
    });
    expect(accepted.statusCode).toBe(200);
  });
});
