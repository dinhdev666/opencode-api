/**
 * Regression tests for the eleventh-audit Responses proposals.
 *
 * Covers B-02, B-09, B-10, B-12, B-16, B-20, B-21, I-01 (Responses), I-02 and
 * F-08. Every test drives the real routes with a scripted completion runner;
 * no live OpenCode server or network access is involved.
 */
import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from "fastify";
import { afterEach, describe, expect, it, vi } from "vitest";

import { registerOpenAiInputTokenRoutes } from "../src/adapter/openai/inputTokens.js";
import { registerOpenAiResponsesRoutes } from "../src/adapter/openai/responses.js";
import { requireApiKey } from "../src/auth.js";
import type { AppContext, CompletionRunner } from "../src/context.js";
import { ApiError, toApiError, toOpenAiError } from "../src/errors.js";
import { createRateLimiters } from "../src/http/rateLimit.js";
import { EMPTY_USAGE, type CompletionEvent, type InternalRequest, type Usage } from "../src/types/internal.js";
import {
  createTestContext,
  defaultModels,
  parseSseJson,
  type TestContextOptions,
} from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/deepseek-v4.1-flash-free";

const apps: FastifyInstance[] = [];

afterEach(async () => {
  while (apps.length > 0) {
    const app = apps.pop();
    if (app) await app.close();
    vi.restoreAllMocks();
  }
});

async function makeApp(
  options: TestContextOptions = {},
  run?: CompletionRunner["run"],
): Promise<FastifyInstance> {
  const base = createTestContext(options);
  const ctx: AppContext =
    run === undefined ? base : { ...base, completion: { ...base.completion, run } };
  const app = Fastify({ requestTimeout: 0, connectionTimeout: 0 });
  app.addHook("preHandler", requireApiKey(ctx.config, createRateLimiters(ctx.config)));
  app.setErrorHandler((error: unknown, _request: FastifyRequest, reply: FastifyReply) => {
    const apiError = error instanceof ApiError ? error : toApiError(error, "Internal server error.");
    return reply.status(apiError.status).send(toOpenAiError(apiError));
  });
  registerOpenAiResponsesRoutes(app, ctx);
  registerOpenAiInputTokenRoutes(app, ctx);
  await app.ready();
  apps.push(app);
  return app;
}

interface SseEvent {
  type: string;
  sequence_number: number;
  [key: string]: unknown;
}

function frames(body: string): Array<{ event?: string; json: SseEvent }> {
  return parseSseJson<SseEvent>(body).map((frame) => ({
    ...(frame.event !== undefined ? { event: frame.event } : {}),
    json: frame.json,
  }));
}

interface UsagePayload {
  input_tokens: number;
  output_tokens: number;
  total_tokens: number;
  input_tokens_details: { cached_tokens: number };
  output_tokens_details: { reasoning_tokens: number };
}

interface ResponseItem {
  id: string;
  type: string;
  status?: string;
  arguments?: string;
  content?: Array<{ type: string; text: string }>;
}

interface ResponsePayload {
  status: string;
  output: ResponseItem[];
  output_text: string;
  usage: UsagePayload | null;
  error: { code: string; message: string } | null;
  text: { format: { type: string; name?: string; schema?: Record<string, unknown> }; verbosity?: string };
  truncation: string;
  x_opencode: {
    session_id: string;
    variant: string | null;
    reused_session: boolean;
    interrupted: boolean;
    cost?: number;
    dropped_input_items?: number;
  };
}

interface OpenAiError {
  error: { type: string; code: string; param: string | null; message: string };
}

function startEvent(request: InternalRequest): CompletionEvent {
  return {
    kind: "start",
    sessionId: "ses_audit",
    messageId: "msg_audit",
    model: request.model,
    agent: "build",
    reusedSession: false,
    reasoningEnabled: false,
  };
}

const USAGE: Usage = { ...EMPTY_USAGE, inputTokens: 6, outputTokens: 4, totalTokens: 10 };

async function postResponses(
  app: FastifyInstance,
  payload: Record<string, unknown>,
): Promise<{ statusCode: number; json: Record<string, unknown>; raw: string }> {
  const response = await app.inject({ method: "POST", url: "/v1/responses", headers: AUTH, payload });
  const contentType = String(response.headers["content-type"] ?? "");
  const json = contentType.includes("application/json")
    ? (response.json() as Record<string, unknown>)
    : {};
  return { statusCode: response.statusCode, json, raw: response.payload };
}

async function postInputTokens(
  app: FastifyInstance,
  payload: Record<string, unknown>,
): Promise<{ statusCode: number; json: Record<string, unknown> }> {
  const response = await app.inject({
    method: "POST",
    url: "/v1/responses/input_tokens",
    headers: AUTH,
    payload,
  });
  return { statusCode: response.statusCode, json: response.json() as Record<string, unknown> };
}

describe("B-02 responses echo text as { format }", () => {
  it("nests the echoed format on buffered and streamed objects", async () => {
    const app = await makeApp();
    const buffered = await postResponses(app, { model: MODEL, input: "hi" });
    expect((buffered.json as unknown as ResponsePayload).text).toEqual({ format: { type: "text" } });

    const streamed = await postResponses(app, { model: MODEL, input: "hi", stream: true });
    const created = frames(streamed.raw)[0]?.json["response"] as ResponsePayload;
    const completed = frames(streamed.raw).at(-1)?.json["response"] as ResponsePayload;
    expect(created.text).toEqual({ format: { type: "text" } });
    expect(completed.text).toEqual({ format: { type: "text" } });
  });
});

describe("B-09 streamed function-call arguments", () => {
  it("announces an empty arguments string and emits the full value once through deltas", async () => {
    const args = '{"q":"x"}';
    const app = await makeApp({
      script: (request): CompletionEvent[] => [
        startEvent(request),
        { kind: "tool_calls", calls: [{ id: "call_1", name: "lookup", arguments: args }] },
        { kind: "end", finishReason: "tool_calls", usage: USAGE, messageId: "msg_audit" },
      ],
    });

    const response = await postResponses(app, { model: MODEL, input: "use it", stream: true });
    expect(response.statusCode).toBe(200);
    const parsed = frames(response.raw);
    const added = parsed.find((frame) => frame.json.type === "response.output_item.added");
    const announced = added?.json["item"] as ResponseItem | undefined;
    expect(announced?.type).toBe("function_call");
    expect(announced?.arguments).toBe("");

    const deltas = parsed
      .filter((frame) => frame.json.type === "response.function_call_arguments.delta")
      .map((frame) => frame.json["delta"] as string);
    expect(deltas.join("")).toBe(args);
    expect((announced?.arguments ?? "") + deltas.join("")).toBe(args);

    const argumentsDone = parsed.find((frame) => frame.json.type === "response.function_call_arguments.done");
    expect(argumentsDone?.json["arguments"]).toBe(args);

    const itemDone = parsed.find((frame) => frame.json.type === "response.output_item.done");
    expect((itemDone?.json["item"] as ResponseItem | undefined)?.arguments).toBe(args);

    const terminal = parsed.find((frame) => frame.json.type === "response.completed");
    const body = terminal?.json["response"] as ResponsePayload;
    const call = body.output.find((item) => item.type === "function_call");
    expect(call?.arguments).toBe(args);
  });
});

describe("B-10 streamed terminal errors keep usage and cost", () => {
  it("adopts usage and cost carried on the error event", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => [
        startEvent(request),
        { kind: "text_delta", text: "partial", ordinal: 0 },
        {
          kind: "error",
          error: new ApiError(502, "upstream_error", "boom"),
          usage: { ...USAGE, inputTokens: 9, outputTokens: 5, totalTokens: 14 },
          cost: 0.12,
        },
      ],
    });

    const response = await postResponses(app, { model: MODEL, input: "go", stream: true });
    expect(response.statusCode).toBe(200);
    const failed = frames(response.raw).find((frame) => frame.json.type === "response.failed");
    const body = failed?.json["response"] as ResponsePayload;
    expect(body.status).toBe("failed");
    expect(body.usage).toMatchObject({ input_tokens: 9, output_tokens: 5, total_tokens: 14 });
    expect(body.x_opencode.cost).toBe(0.12);
  });

  it("keeps usage reported before an error event that omits it", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => [
        startEvent(request),
        { kind: "text_delta", text: "partial", ordinal: 0 },
        { kind: "usage", usage: { ...USAGE, inputTokens: 7, outputTokens: 2, totalTokens: 9 } },
        { kind: "error", error: new ApiError(502, "upstream_error", "boom") },
      ],
    });

    const response = await postResponses(app, { model: MODEL, input: "go", stream: true });
    const failed = frames(response.raw).find((frame) => frame.json.type === "response.failed");
    const body = failed?.json["response"] as ResponsePayload;
    expect(body.status).toBe("failed");
    expect(body.usage).toMatchObject({ input_tokens: 7, output_tokens: 2, total_tokens: 9 });
    expect(body.x_opencode.cost).toBeUndefined();
  });
});

describe("B-12 buffered failed responses", () => {
  it("renders status failed with error, partial output, usage, cost and session metadata", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => [
        startEvent(request),
        { kind: "text_delta", text: "partial", ordinal: 0 },
        {
          kind: "error",
          error: new ApiError(502, "upstream_error", "boom"),
          usage: { ...USAGE, inputTokens: 8, outputTokens: 3, totalTokens: 11 },
          cost: 0.25,
        },
      ],
    });

    const response = await postResponses(app, { model: MODEL, input: "go" });
    expect(response.statusCode).toBe(200);
    const body = response.json as unknown as ResponsePayload;
    expect(body.status).toBe("failed");
    expect(body.error).toEqual({ code: "upstream_error", message: "boom" });
    expect(body.output_text).toBe("partial");
    expect(body.output.map((item) => item.type)).toEqual(["message"]);
    expect(body.usage).toMatchObject({ input_tokens: 8, output_tokens: 3, total_tokens: 11 });
    expect(body.x_opencode.cost).toBe(0.25);
    expect(body.x_opencode.session_id).toBe("ses_audit");
  });

  it("reports null usage on a buffered failure before any usage event", async () => {
    const app = await makeApp({
      script: (request): CompletionEvent[] => [
        startEvent(request),
        { kind: "text_delta", text: "partial", ordinal: 0 },
        { kind: "error", error: new ApiError(502, "upstream_error", "boom") },
      ],
    });
    const response = await postResponses(app, { model: MODEL, input: "go" });
    expect(response.statusCode).toBe(200);
    const body = response.json as unknown as ResponsePayload;
    expect(body.status).toBe("failed");
    expect(body.usage).toBeNull();
    expect(body.x_opencode.cost).toBeUndefined();
  });

  it("still reports a yielded first-event error with a real HTTP status", async () => {
    const app = await makeApp({
      script: (): CompletionEvent[] => [
        {
          kind: "error",
          error: new ApiError(503, "upstream_error", "no session", { code: "upstream_unavailable" }),
        },
      ],
    });
    const response = await postResponses(app, { model: MODEL, input: "go" });
    expect(response.statusCode).toBe(503);
    const error = (response.json as unknown as OpenAiError).error;
    expect(error.code).toBe("upstream_unavailable");
  });

  it("renders a failed response when the generator throws after its first event", async () => {
    const app = await makeApp({}, async function* (request: InternalRequest): AsyncGenerator<CompletionEvent> {
      yield startEvent(request);
      yield { kind: "text_delta", text: "partial", ordinal: 0 };
      throw new ApiError(502, "upstream_error", "boom");
    });
    const response = await postResponses(app, { model: MODEL, input: "go" });
    expect(response.statusCode).toBe(200);
    const body = response.json as unknown as ResponsePayload;
    expect(body.status).toBe("failed");
    expect(body.error).toEqual({ code: "upstream_error", message: "boom" });
    expect(body.output_text).toBe("partial");
  });
});

describe("B-16 malformed input items name the actual field", () => {
  it("selects the union branch from the item discriminator", async () => {
    const app = await makeApp();
    const cases: Array<{ item: Record<string, unknown>; param: string }> = [
      { item: { role: "user", content: 5 }, param: "input.0.content" },
      { item: { type: "function_call_output", call_id: "c1", output: 5 }, param: "input.0.output" },
      { item: { type: "reasoning", summary: 5 }, param: "input.0.summary" },
      { item: { type: "function_call", call_id: "c1" }, param: "input.0.name" },
      { item: { type: "bogus", id: "x" }, param: "input.0.type" },
    ];
    for (const entry of cases) {
      const response = await postResponses(app, {
        model: MODEL,
        input: [entry.item, { role: "user", content: "Hi" }],
      });
      expect(response.statusCode, JSON.stringify(entry.item)).toBe(400);
      const error = (response.json as unknown as OpenAiError).error;
      expect(error.code, JSON.stringify(entry.item)).toBe("invalid_request");
      expect(error.param, JSON.stringify(entry.item)).toBe(entry.param);
      expect(error.message).toContain(`input.0`);
    }
  });
});

describe("B-20 / I-02 input_tokens shares Responses validation", () => {
  it("does not count reasoning replay items the renderer drops", async () => {
    const app = await makeApp();
    const reasoning = {
      type: "reasoning",
      id: "rs_1",
      summary: [{ type: "summary_text", text: "hidden thought ".repeat(80) }],
      content: [{ type: "reasoning_text", text: "more hidden thought ".repeat(80) }],
    };
    const plain = await postInputTokens(app, { model: MODEL, input: [{ role: "user", content: "hello there" }] });
    const withReasoning = await postInputTokens(app, {
      model: MODEL,
      input: [reasoning, { role: "user", content: "hello there" }],
    });
    expect(plain.statusCode).toBe(200);
    expect(withReasoning.statusCode).toBe(200);
    expect(withReasoning.json["input_tokens"]).toBe(plain.json["input_tokens"]);

    const onlyReasoning = await postInputTokens(app, { model: MODEL, input: [reasoning] });
    expect(onlyReasoning.statusCode).toBe(400);
    expect((onlyReasoning.json as unknown as OpenAiError).error.param).toBe("input");
  });

  it("rejects unknown, null and whitespace items like the run endpoint", async () => {
    const app = await makeApp();
    const cases: Array<{ input: unknown[]; param: string }> = [
      { input: [{ type: "bogus", id: "x" }], param: "input.0.type" },
      { input: [null], param: "input.0" },
      { input: [{ role: "user", content: "   " }], param: "input" },
    ];
    for (const entry of cases) {
      const response = await postInputTokens(app, { model: MODEL, input: entry.input });
      expect(response.statusCode, JSON.stringify(entry.input)).toBe(400);
      const error = (response.json as unknown as OpenAiError).error;
      expect(error.code).toBe("invalid_request");
      expect(error.param, JSON.stringify(entry.input)).toBe(entry.param);
    }
  });

  it("rejects unsupported fields the run endpoint rejects", async () => {
    const app = await makeApp();
    const cases: Array<{ extra: Record<string, unknown>; param: string }> = [
      { extra: { tools: [{ type: "function", name: "lookup", strict: true }] }, param: "tools.strict" },
      { extra: { previous_response_id: "resp_1" }, param: "previous_response_id" },
      { extra: { store: true }, param: "store" },
      { extra: { text: { format: { type: "json_schema", name: "a", schema: {}, strict: true } } }, param: "text.format.strict" },
      { extra: { reasoning: { effort: "banana" } }, param: "reasoning.effort" },
    ];
    for (const entry of cases) {
      const response = await postInputTokens(app, { model: MODEL, input: "hello", ...entry.extra });
      expect(response.statusCode, JSON.stringify(entry.extra)).toBe(400);
      const error = (response.json as unknown as OpenAiError).error;
      expect(["invalid_request", "unsupported_parameter"]).toContain(error.code);
      expect(error.param, JSON.stringify(entry.extra)).toBe(entry.param);
    }
  });

  it("accepts null optionals and counts refusal text", async () => {
    const app = await makeApp();
    const refused = await postInputTokens(app, {
      model: MODEL,
      input: [{ role: "user", content: [{ type: "refusal", refusal: "x".repeat(400) }] }],
      instructions: null,
      tools: null,
    });
    expect(refused.statusCode).toBe(200);
    expect(refused.json["input_tokens"]).toBeGreaterThan(1);
  });

  it("rejects non-runnable media shapes like the run endpoint without fetching", async () => {
    const app = await makeApp();
    const cases: Array<{ content: Record<string, unknown>; code: string }> = [
      { content: { type: "input_image", file_id: "file-abc" }, code: "unsupported_file_reference" },
      { content: { type: "input_file" }, code: "invalid_request" },
    ];
    for (const entry of cases) {
      const response = await postInputTokens(app, {
        model: MODEL,
        input: [{ role: "user", content: [entry.content] }],
      });
      expect(response.statusCode, JSON.stringify(entry.content)).toBe(400);
      expect((response.json as unknown as OpenAiError).error.code).toBe(entry.code);
    }
  });
});

describe("B-21 / F-08 verbosity and truncation policy", () => {
  it("maps text.verbosity to a system prompt instruction and echoes it on both paths", async () => {
    let captured: InternalRequest | undefined;
    const app = await makeApp({ onRun: (request) => (captured = request) });
    const buffered = await postResponses(app, {
      model: MODEL,
      input: "Explain.",
      instructions: "Be accurate.",
      text: { verbosity: "high" },
    });
    expect(buffered.statusCode).toBe(200);
    const body = buffered.json as unknown as ResponsePayload;
    expect(body.text).toEqual({ format: { type: "text" }, verbosity: "high" });
    const system = captured?.messages[0];
    expect(system?.role).toBe("system");
    expect(system?.text).toContain("Be accurate.");
    expect(system?.text.toLowerCase()).toContain("thorough");

    const streamed = await postResponses(app, {
      model: MODEL,
      input: "Explain.",
      text: { verbosity: "low" },
      stream: true,
    });
    const terminal = frames(streamed.raw).at(-1)?.json["response"] as ResponsePayload;
    expect(terminal.text).toEqual({ format: { type: "text" }, verbosity: "low" });
    const created = frames(streamed.raw)[0]?.json["response"] as ResponsePayload;
    expect(created.text.verbosity).toBe("low");
  });

  it("rejects an unknown verbosity and an arbitrary truncation value", async () => {
    const app = await makeApp();
    const badVerbosity = await postResponses(app, {
      model: MODEL,
      input: "hi",
      text: { verbosity: "loud" },
    });
    expect(badVerbosity.statusCode).toBe(400);
    const verbosityError = (badVerbosity.json as unknown as OpenAiError).error;
    expect(verbosityError.code).toBe("invalid_request");
    expect(verbosityError.param).toBe("text.verbosity");

    const badTruncation = await postResponses(app, { model: MODEL, input: "hi", truncation: "sometimes" });
    expect(badTruncation.statusCode).toBe(400);
    const truncationError = (badTruncation.json as unknown as OpenAiError).error;
    expect(truncationError.code).toBe("invalid_request");
    expect(truncationError.param).toBe("truncation");
  });

  it("truncation auto drops oldest input messages and reports the count", async () => {
    const models = defaultModels().map((model) =>
      model.modelID === "big-pickle" ? { ...model, limit: { context: 100, output: 20 } } : model,
    );
    const captured: InternalRequest[] = [];
    const app = await makeApp({ models, onRun: (request) => captured.push(request) });
    const old = "old ".repeat(120);
    const latest = "latest";
    const buffered = await postResponses(app, {
      model: "opencode/big-pickle",
      input: [
        { role: "user", content: old },
        { role: "user", content: latest },
      ],
      truncation: "auto",
    });
    expect(buffered.statusCode).toBe(200);
    const body = buffered.json as unknown as ResponsePayload;
    expect(body.truncation).toBe("auto");
    expect(body.x_opencode.dropped_input_items).toBe(1);
    const sent = captured[0]?.messages ?? [];
    expect(sent.map((message) => message.text)).toEqual([latest]);
    expect(body.output_text).toBe("Hello world");

    const streamed = await postResponses(app, {
      model: "opencode/big-pickle",
      input: [
        { role: "user", content: old },
        { role: "user", content: latest },
      ],
      truncation: "auto",
      stream: true,
    });
    const terminal = frames(streamed.raw).at(-1)?.json["response"] as ResponsePayload;
    expect(terminal.truncation).toBe("auto");
    expect(terminal.x_opencode.dropped_input_items).toBe(1);
    expect(captured[1]?.messages.map((message) => message.text)).toEqual([latest]);
  });

  it("truncation disabled never drops history and omits the dropped count", async () => {
    const models = defaultModels().map((model) =>
      model.modelID === "big-pickle" ? { ...model, limit: { context: 100, output: 20 } } : model,
    );
    const captured: InternalRequest[] = [];
    const app = await makeApp({ models, onRun: (request) => captured.push(request) });
    const old = "old ".repeat(120);
    const response = await postResponses(app, {
      model: "opencode/big-pickle",
      input: [
        { role: "user", content: old },
        { role: "user", content: "latest" },
      ],
    });
    expect(response.statusCode).toBe(200);
    const body = response.json as unknown as ResponsePayload;
    expect(body.truncation).toBe("disabled");
    expect(body.x_opencode.dropped_input_items).toBeUndefined();
    expect(captured[0]?.messages).toHaveLength(2);
  });

  it("truncation auto reports zero drops when the input fits", async () => {
    const app = await makeApp();
    const response = await postResponses(app, {
      model: MODEL,
      input: [
        { role: "user", content: "one" },
        { role: "assistant", content: "two" },
        { role: "user", content: "three" },
      ],
      truncation: "auto",
    });
    expect(response.statusCode).toBe(200);
    const body = response.json as unknown as ResponsePayload;
    expect(body.truncation).toBe("auto");
    expect(body.x_opencode.dropped_input_items).toBe(0);
  });
});

describe("I-01 Responses pure validation precedes model and media work", () => {
  it("rejects invalid pure options before resolving the model", async () => {
    const ctx = createTestContext();
    const spy = vi.spyOn(ctx.models, "resolve");
    const app = Fastify({ requestTimeout: 0, connectionTimeout: 0 });
    app.addHook("preHandler", requireApiKey(ctx.config, createRateLimiters(ctx.config)));
    app.setErrorHandler((error: unknown, _request: FastifyRequest, reply: FastifyReply) => {
      const apiError = error instanceof ApiError ? error : toApiError(error, "Internal server error.");
      return reply.status(apiError.status).send(toOpenAiError(apiError));
    });
    registerOpenAiResponsesRoutes(app, ctx);
    await app.ready();
    apps.push(app);

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: "does-not-exist",
        input: "hi",
        tools: [{ type: "function", name: "lookup", strict: true }],
      },
    });
    expect(response.statusCode).toBe(400);
    const error = (response.json() as OpenAiError).error;
    expect(error.code).toBe("unsupported_parameter");
    expect(error.param).toBe("tools.strict");
    expect(spy).not.toHaveBeenCalled();
  });

  it("rejects invalid pure options before media resolution", async () => {
    const app = await makeApp({ config: { allowPrivateMediaUrls: true } });
    const mediaInput = [
      {
        role: "user",
        content: [
          { type: "input_text", text: "look" },
          { type: "input_image", image_url: "ftp://invalid.example/x.png" },
        ],
      },
    ];
    const cases: Array<{ extra: Record<string, unknown>; code: string; param: string }> = [
      {
        extra: { tools: [{ type: "function", name: "lookup", strict: true }] },
        code: "unsupported_parameter",
        param: "tools.strict",
      },
      {
        extra: { reasoning: { effort: "banana" } },
        code: "invalid_request",
        param: "reasoning.effort",
      },
      {
        extra: { text: { format: { type: "json_schema", name: "a", schema: {}, strict: true } } },
        code: "unsupported_parameter",
        param: "text.format.strict",
      },
    ];
    for (const entry of cases) {
      const response = await postResponses(app, { model: MODEL, input: mediaInput, ...entry.extra });
      expect(response.statusCode, JSON.stringify(entry.extra)).toBe(400);
      const error = (response.json as unknown as OpenAiError).error;
      expect(error.code, JSON.stringify(entry.extra)).toBe(entry.code);
      expect(error.param, JSON.stringify(entry.extra)).toBe(entry.param);
    }
  });

  it("rejects malformed media shapes before resolving the model", async () => {
    const ctx = createTestContext();
    const spy = vi.spyOn(ctx.models, "resolve");
    const app = Fastify({ requestTimeout: 0, connectionTimeout: 0 });
    app.addHook("preHandler", requireApiKey(ctx.config, createRateLimiters(ctx.config)));
    app.setErrorHandler((error: unknown, _request: FastifyRequest, reply: FastifyReply) => {
      const apiError = error instanceof ApiError ? error : toApiError(error, "Internal server error.");
      return reply.status(apiError.status).send(toOpenAiError(apiError));
    });
    registerOpenAiResponsesRoutes(app, ctx);
    registerOpenAiInputTokenRoutes(app, ctx);
    await app.ready();
    apps.push(app);

    const cases: Array<{ content: Record<string, unknown>; code: string }> = [
      { content: { type: "input_image", file_id: "file-abc" }, code: "unsupported_file_reference" },
      { content: { type: "input_file" }, code: "invalid_request" },
    ];
    for (const entry of cases) {
      for (const url of ["/v1/responses", "/v1/responses/input_tokens"]) {
        const response = await app.inject({
          method: "POST",
          url,
          headers: AUTH,
          payload: { model: "does-not-exist", input: [{ role: "user", content: [entry.content] }] },
        });
        expect(response.statusCode, `${url} ${JSON.stringify(entry.content)}`).toBe(400);
        expect((response.json() as OpenAiError).error.code).toBe(entry.code);
      }
    }
    expect(spy).not.toHaveBeenCalled();
  });
});
