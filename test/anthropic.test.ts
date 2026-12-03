/**
 * Anthropic surface tests: `POST /v1/messages` and `POST /v1/messages/count_tokens`.
 *
 * Everything runs against the scripted completion runner in
 * `test/helpers/context.ts`; no live OpenCode server is involved.
 */
import { createServer } from "node:http";
import type { FastifyInstance } from "fastify";
import { afterEach, describe, expect, it } from "vitest";

import { ApiError } from "../src/errors.js";
import { buildServer } from "../src/server.js";
import { EMPTY_USAGE, type CompletionEvent, type InternalRequest, type Usage } from "../src/types/internal.js";
import { createTestContext, defaultScript, parseSse, type TestContextOptions } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "deepseek-v4.1-flash-free";
const CANONICAL_MODEL = "opencode/deepseek-v4.1-flash-free";
/** 1x1 PNG, used to exercise base64 image blocks. */
const PNG_1X1 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

interface AnthropicResponseBody {
  id: string;
  type: string;
  role: string;
  model: string;
  content: Array<Record<string, unknown>>;
  stop_reason: string | null;
  stop_sequence: string | null;
  usage: Record<string, number>;
  x_opencode: Record<string, unknown>;
}

interface AnthropicErrorBody {
  type: string;
  error: { type: string; message: string };
}

interface StreamFrame {
  type: string;
  index?: number;
  content_block?: { type?: string; id?: string; name?: string };
  delta?: { type?: string; stop_reason?: string | null; partial_json?: string; signature?: string };
  usage?: Record<string, number>;
  message?: { id?: string; model?: string; role?: string };
}

function usage(inputTokens: number, outputTokens: number, reasoningTokens = 0): Usage {
  return {
    ...EMPTY_USAGE,
    inputTokens,
    outputTokens,
    reasoningTokens,
    totalTokens: inputTokens + outputTokens + reasoningTokens,
  };
}

const apps: FastifyInstance[] = [];

afterEach(async () => {
  await Promise.all(apps.splice(0).map((app) => app.close()));
});

async function serverWith(options: TestContextOptions = {}): Promise<{ app: FastifyInstance }> {
  const ctx = createTestContext(options);
  const app = await buildServer(ctx);
  apps.push(app);
  return { app };
}

async function post(
  app: FastifyInstance,
  url: string,
  payload: unknown,
  headers: Record<string, string> = {},
): Promise<{ statusCode: number; body: string }> {
  const response = await app.inject({
    method: "POST",
    url,
    headers: { ...AUTH, "content-type": "application/json", ...headers },
    payload: payload as object,
  });
  return { statusCode: response.statusCode, body: response.body };
}

describe("POST /v1/messages", () => {
  it("returns an Anthropic message payload with the Anthropic usage shape", async () => {
    const { app } = await serverWith({ script: (request) => defaultScript(request) });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 128,
      messages: [{ role: "user", content: "Say hello" }],
    });

    expect(response.statusCode).toBe(200);
    const body = JSON.parse(response.body) as AnthropicResponseBody;

    expect(body.type).toBe("message");
    expect(body.role).toBe("assistant");
    expect(body.id).toMatch(/^msg_[0-9a-f]{24}$/);
    expect(body.model).toBe(CANONICAL_MODEL);
    expect(body.content).toEqual([{ type: "text", text: "Hello world" }]);
    expect(body.stop_reason).toBe("end_turn");
    expect(body.stop_sequence).toBeNull();
    expect(body.usage).toEqual({
      input_tokens: 12,
      output_tokens: 4,
      cache_creation_input_tokens: 0,
      cache_read_input_tokens: 0,
    });
    expect(body.x_opencode).toEqual({
      session_id: "ses_test",
      agent: "build",
      variant: null,
      reused_session: false,
      native_tool_calls: 0,
    });
    // The Anthropic spec has no `object` field.
    expect((body as unknown as Record<string, unknown>)["object"]).toBeUndefined();
  });

  it("accepts the x-api-key header and rejects a missing key with the Anthropic error shape", async () => {
    const { app } = await serverWith();

    const authorised = await app.inject({
      method: "POST",
      url: "/v1/messages",
      headers: { "x-api-key": "test-key", "content-type": "application/json" },
      payload: { model: MODEL, max_tokens: 16, messages: [{ role: "user", content: "hi" }] },
    });
    expect(authorised.statusCode).toBe(200);

    const denied = await app.inject({
      method: "POST",
      url: "/v1/messages",
      headers: { "content-type": "application/json" },
      payload: { model: MODEL, max_tokens: 16, messages: [{ role: "user", content: "hi" }] },
    });
    expect(denied.statusCode).toBe(401);
    const error = JSON.parse(denied.body) as AnthropicErrorBody;
    expect(error.type).toBe("error");
    expect(error.error.type).toBe("authentication_error");
  });

  it("resolves image blocks into attachments and forwards conversation headers", async () => {
    const capture: { request?: InternalRequest } = {};
    const { app } = await serverWith({
      onRun: (request) => {
        capture.request = request;
      },
    });

    const response = await post(
      app,
      "/v1/messages",
      {
        model: MODEL,
        max_tokens: 64,
        messages: [
          {
            role: "user",
            content: [
              { type: "text", text: "What is this?" },
              { type: "image", source: { type: "base64", media_type: "image/png", data: PNG_1X1 } },
            ],
          },
        ],
      },
      { "x-conversation-id": "conv-42", "x-opencode-agent": "plan" },
    );

    expect(response.statusCode).toBe(200);
    const attachment = capture.request?.messages[0]?.attachments?.[0];
    expect(capture.request?.messages[0]?.role).toBe("user");
    expect(capture.request?.messages[0]?.text).toBe("What is this?");
    expect(attachment?.mime).toBe("image/png");
    expect(attachment?.kind).toBe("image");
    expect(capture.request?.conversationKey).toBe("conv-42");
    expect(capture.request?.agent).toBe("plan");
    expect(capture.request?.maxTokens).toBe(64);
  });

  it("resolves the media blocks of one message concurrently, keeping declaration order", async () => {
    const fixture = createServer((_request, response) => {
      setTimeout(() => {
        response.writeHead(200, { "content-type": "image/png" });
        response.end(Buffer.from(PNG_1X1, "base64"));
      }, 60);
    });
    await new Promise<void>((resolve) => fixture.listen(0, "127.0.0.1", resolve));
    const address = fixture.address();
    if (address === null || typeof address === "string") throw new Error("fixture server did not bind a TCP port");
    const base = `http://127.0.0.1:${address.port}`;

    const capture: { request?: InternalRequest } = {};
    const { app } = await serverWith({
      onRun: (request) => {
        capture.request = request;
      },
    });
    try {
      const started = performance.now();
      const response = await post(app, "/v1/messages", {
        model: MODEL,
        max_tokens: 64,
        messages: [
          {
            role: "user",
            content: [
              { type: "image", source: { type: "url", url: `${base}/first.png` } },
              { type: "image", source: { type: "url", url: `${base}/second.png` } },
            ],
          },
        ],
      });
      const elapsed = performance.now() - started;

      expect(response.statusCode).toBe(200);
      const origins = capture.request?.messages[0]?.attachments?.map((attachment) => attachment.origin);
      expect(origins).toEqual([`${base}/first.png`, `${base}/second.png`]);
      // Serial resolution would need at least 120 ms for two 60 ms responses.
      expect(elapsed).toBeLessThan(110);
    } finally {
      fixture.closeAllConnections();
      await new Promise<void>((resolve) => fixture.close(() => resolve()));
    }
  });

  it("turns scripted tool calls into tool_use blocks with parsed input", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_tools",
        messageId: "msg_tools",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "text_delta", text: "Checking the weather.", ordinal: 0 },
      { kind: "tool_calls", calls: [{ id: "toolu_1", name: "get_weather", arguments: '{"city":"Hanoi"}' }] },
      { kind: "usage", usage: usage(9, 6) },
      { kind: "end", finishReason: "tool_calls", usage: usage(9, 6), messageId: "msg_tools" },
    ];
    const { app } = await serverWith({ script: () => events });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      messages: [{ role: "user", content: "Weather in Hanoi?" }],
      tools: [{ name: "get_weather", description: "Look up weather", input_schema: { type: "object" } }],
    });

    expect(response.statusCode).toBe(200);
    const body = JSON.parse(response.body) as AnthropicResponseBody;
    expect(body.content).toEqual([
      { type: "text", text: "Checking the weather." },
      { type: "tool_use", id: "toolu_1", name: "get_weather", input: { city: "Hanoi" } },
    ]);
    expect(body.stop_reason).toBe("tool_use");
  });

  it("emits a thinking block with a deterministic signature when thinking is enabled", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_think",
        messageId: "msg_think",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: true,
      },
      { kind: "reasoning_delta", text: "Weighing the options.", ordinal: 0 },
      { kind: "reasoning_end", text: "Weighing the options.", ordinal: 0 },
      { kind: "text_delta", text: "Answer.", ordinal: 0 },
      { kind: "end", finishReason: "stop", usage: usage(5, 7), messageId: "msg_think" },
    ];
    const { app } = await serverWith({ script: () => events });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      thinking: { type: "enabled", budget_tokens: 4_000 },
      messages: [{ role: "user", content: "Think about it" }],
    });

    expect(response.statusCode).toBe(200);
    const body = JSON.parse(response.body) as AnthropicResponseBody;
    expect(body.content[0]?.["type"]).toBe("thinking");
    expect(body.content[0]?.["thinking"]).toBe("Weighing the options.");
    const signature = body.content[0]?.["signature"];
    expect(typeof signature).toBe("string");
    // The signature subject is the upstream assistant message id of the turn.
    expect(Buffer.from(String(signature), "base64").toString("utf8")).toBe("opencode-api:msg_think");
    expect(body.content[1]).toEqual({ type: "text", text: "Answer." });
  });

  it("streams a signature_delta before the thinking block stop, matching the buffered signature", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_sig",
        messageId: "msg_sig",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: true,
      },
      { kind: "reasoning_delta", text: "Considering.", ordinal: 0 },
      { kind: "reasoning_end", text: "Considering.", ordinal: 0 },
      { kind: "text_delta", text: "Done.", ordinal: 0 },
      { kind: "end", finishReason: "stop", usage: usage(5, 2), messageId: "msg_sig" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      thinking: { type: "enabled", budget_tokens: 2_048 },
      messages: [{ role: "user", content: "Think about it" }],
    });

    const streamed = await post(app, "/v1/messages", payload(true));
    const buffered = await post(app, "/v1/messages", payload(false));
    expect(streamed.statusCode).toBe(200);
    expect(buffered.statusCode).toBe(200);

    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const signatureAt = payloads.findIndex(
      (frame) => frame.type === "content_block_delta" && frame.delta?.type === "signature_delta",
    );
    const thinkingStopAt = payloads.findIndex(
      (frame) => frame.type === "content_block_stop" && frame.index === 0,
    );
    expect(signatureAt).toBeGreaterThan(-1);
    expect(thinkingStopAt).toBeGreaterThan(signatureAt);

    const bufferedBody = JSON.parse(buffered.body) as AnthropicResponseBody;
    const bufferedSignature = bufferedBody.content[0]?.["signature"];
    expect(typeof bufferedSignature).toBe("string");
    expect(payloads[signatureAt]?.delta?.signature).toBe(bufferedSignature);
    expect(Buffer.from(String(bufferedSignature), "base64").toString("utf8")).toBe("opencode-api:msg_sig");
  });

  it("keeps one thinking and one text block across agent steps", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_multi",
        messageId: "msg_multi",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: true,
      },
      { kind: "reasoning_delta", text: "Weighing.", ordinal: 0 },
      { kind: "reasoning_end", text: "Weighing.", ordinal: 0 },
      { kind: "text_delta", text: "First", ordinal: 0 },
      { kind: "text_end", text: "First", ordinal: 0 },
      { kind: "text_delta", text: " second", ordinal: 0 },
      { kind: "text_end", text: " second", ordinal: 0 },
      { kind: "end", finishReason: "stop", usage: usage(8, 4), messageId: "msg_multi" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      thinking: { type: "enabled", budget_tokens: 2_048 },
      messages: [{ role: "user", content: "Two steps" }],
    });

    const streamed = await post(app, "/v1/messages", payload(true));
    const buffered = await post(app, "/v1/messages", payload(false));
    expect(streamed.statusCode).toBe(200);
    expect(buffered.statusCode).toBe(200);

    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const startedTypes = payloads
      .filter((frame) => frame.type === "content_block_start")
      .map((frame) => frame.content_block?.type);
    const bufferedBody = JSON.parse(buffered.body) as AnthropicResponseBody;
    expect(startedTypes).toEqual(bufferedBody.content.map((block) => block["type"]));
    expect(startedTypes).toEqual(["thinking", "text"]);

    // The second step continues the open text block instead of opening a new one.
    const textDeltas = payloads.filter((frame) => frame.delta?.type === "text_delta");
    expect(textDeltas.map((frame) => frame.index)).toEqual([1, 1]);
  });

  it("uses the assistant id reported by the end event for the thinking signature", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_late",
        messageId: "",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: true,
      },
      { kind: "reasoning_delta", text: "Only thinking.", ordinal: 0 },
      { kind: "reasoning_end", text: "Only thinking.", ordinal: 0 },
      { kind: "end", finishReason: "stop", usage: usage(4, 1), messageId: "msg_late" },
    ];
    const { app } = await serverWith({ script: () => events });

    const streamed = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      stream: true,
      thinking: { type: "enabled", budget_tokens: 2_048 },
      messages: [{ role: "user", content: "Think only" }],
    });
    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const signature = payloads.find((frame) => frame.delta?.type === "signature_delta")?.delta?.signature;

    expect(Buffer.from(String(signature), "base64").toString("utf8")).toBe("opencode-api:msg_late");
  });

  it("matches the buffered signature when the assistant id only arrives on step events", async () => {
    // The real orchestrator yields `start` before the upstream id is known and
    // reports it on the step-scoped end events; both adapters must key the
    // thinking signature on the same subject in that case.
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_step_sig",
        messageId: "",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: true,
      },
      { kind: "reasoning_delta", text: "Considering.", ordinal: 0 },
      { kind: "reasoning_end", text: "Considering.", ordinal: 0, messageId: "msg_step_sig" },
      { kind: "text_delta", text: "Done.", ordinal: 0 },
      { kind: "text_end", text: "Done.", ordinal: 0, messageId: "msg_step_sig" },
      { kind: "end", finishReason: "stop", usage: usage(5, 2), messageId: "msg_step_sig" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      thinking: { type: "enabled", budget_tokens: 2_048 },
      messages: [{ role: "user", content: "Think about it" }],
    });

    const streamed = await post(app, "/v1/messages", payload(true));
    const buffered = await post(app, "/v1/messages", payload(false));
    expect(streamed.statusCode).toBe(200);
    expect(buffered.statusCode).toBe(200);

    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const signatureAt = payloads.findIndex(
      (frame) => frame.type === "content_block_delta" && frame.delta?.type === "signature_delta",
    );
    expect(signatureAt).toBeGreaterThan(-1);

    const bufferedBody = JSON.parse(buffered.body) as AnthropicResponseBody;
    const bufferedSignature = bufferedBody.content[0]?.["signature"];
    expect(typeof bufferedSignature).toBe("string");
    expect(Buffer.from(String(bufferedSignature), "base64").toString("utf8")).toBe("opencode-api:msg_step_sig");
    expect(payloads[signatureAt]?.delta?.signature).toBe(bufferedSignature);
  });

  it("maps a length finish reason to max_tokens", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_len",
        messageId: "msg_len",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "text_delta", text: "Truncated", ordinal: 0 },
      { kind: "end", finishReason: "length", usage: usage(3, 1), messageId: "msg_len" },
    ];
    const { app } = await serverWith({ script: () => events });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 1,
      messages: [{ role: "user", content: "Write a book" }],
    });

    expect(response.statusCode).toBe(200);
    const body = JSON.parse(response.body) as AnthropicResponseBody;
    expect(body.stop_reason).toBe("max_tokens");
  });

  it("rejects a body without max_tokens", async () => {
    const { app } = await serverWith();

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      messages: [{ role: "user", content: "hi" }],
    });

    expect(response.statusCode).toBe(400);
    const error = JSON.parse(response.body) as AnthropicErrorBody;
    expect(error.type).toBe("error");
    expect(error.error.type).toBe("invalid_request_error");
    expect(error.error.message).toContain("max_tokens");
  });

  it("streams the Anthropic event sequence with increasing block indexes", async () => {
    const streamUsage = usage(7, 2);
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_stream",
        messageId: "msg_stream",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: true,
      },
      { kind: "reasoning_delta", text: "Thinking...", ordinal: 0 },
      { kind: "reasoning_end", text: "Thinking...", ordinal: 0 },
      { kind: "text_delta", text: "Hi", ordinal: 0 },
      { kind: "text_end", text: "Hi", ordinal: 0 },
      { kind: "tool_calls", calls: [{ id: "toolu_2", name: "lookup", arguments: '{"q":"x"}' }] },
      { kind: "usage", usage: streamUsage },
      { kind: "end", finishReason: "tool_calls", usage: streamUsage, messageId: "msg_stream" },
    ];
    const { app } = await serverWith({ script: () => events });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      stream: true,
      thinking: { type: "enabled", budget_tokens: 2_048 },
      messages: [{ role: "user", content: "hi" }],
      tools: [{ name: "lookup", input_schema: { type: "object" } }],
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSse(response.body);
    expect(frames.map((frame) => frame.event)).toEqual([
      "message_start",
      "content_block_start",
      "content_block_delta",
      "content_block_delta",
      "content_block_stop",
      "content_block_start",
      "content_block_delta",
      "content_block_stop",
      "content_block_start",
      "content_block_delta",
      "content_block_stop",
      "message_delta",
      "message_stop",
    ]);

    const payloads = frames.map((frame) => JSON.parse(frame.data) as StreamFrame);
    const first = payloads[0];
    expect(first?.type).toBe("message_start");
    expect(first?.message?.model).toBe(CANONICAL_MODEL);
    expect(first?.message?.role).toBe("assistant");
    expect(first?.message?.id).toMatch(/^msg_[0-9a-f]{24}$/);

    const starts = payloads.filter((payload) => payload.type === "content_block_start");
    expect(starts.map((payload) => [payload.index, payload.content_block?.type])).toEqual([
      [0, "thinking"],
      [1, "text"],
      [2, "tool_use"],
    ]);

    const deltas = payloads.filter((payload) => payload.type === "content_block_delta");
    expect(deltas.map((payload) => [payload.index, payload.delta?.type])).toEqual([
      [0, "thinking_delta"],
      [0, "signature_delta"],
      [1, "text_delta"],
      [2, "input_json_delta"],
    ]);
    expect(deltas[3]?.delta?.partial_json).toBe('{"q":"x"}');

    const stops = payloads.filter((payload) => payload.type === "content_block_stop");
    expect(stops.map((payload) => payload.index)).toEqual([0, 1, 2]);

    const messageDelta = payloads.find((payload) => payload.type === "message_delta");
    expect(messageDelta?.delta?.stop_reason).toBe("tool_use");
    expect(messageDelta?.usage).toEqual({
      output_tokens: 2,
      input_tokens: 7,
      cache_read_input_tokens: 0,
      cache_creation_input_tokens: 0,
    });

    expect(payloads.at(-1)?.type).toBe("message_stop");
    // No OpenAI-style sentinel in the Anthropic stream.
    expect(response.body).not.toContain("[DONE]");
  });

  it("counts reasoning tokens inside output_tokens in both modes", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_usage",
        messageId: "msg_usage",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: true,
      },
      { kind: "text_delta", text: "Answer.", ordinal: 0 },
      { kind: "usage", usage: usage(10, 3, 5) },
      { kind: "end", finishReason: "stop", usage: usage(10, 3, 5), messageId: "msg_usage" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      thinking: { type: "enabled", budget_tokens: 2_048 },
      messages: [{ role: "user", content: "Count the tokens" }],
    });

    const streamed = await post(app, "/v1/messages", payload(true));
    const buffered = await post(app, "/v1/messages", payload(false));
    expect(streamed.statusCode).toBe(200);
    expect(buffered.statusCode).toBe(200);

    const bufferedBody = JSON.parse(buffered.body) as AnthropicResponseBody;
    expect(bufferedBody.usage).toEqual({
      input_tokens: 10,
      output_tokens: 8,
      cache_creation_input_tokens: 0,
      cache_read_input_tokens: 0,
    });

    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const messageDelta = payloads.find((frame) => frame.type === "message_delta");
    expect(messageDelta?.usage).toEqual({
      output_tokens: 8,
      input_tokens: 10,
      cache_read_input_tokens: 0,
      cache_creation_input_tokens: 0,
    });
  });

  it("normalises streamed tool-call arguments exactly like the buffered payload", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_args",
        messageId: "msg_args",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "tool_calls", calls: [{ id: "toolu_arr", name: "lookup", arguments: "[1,2]" }] },
      { kind: "usage", usage: usage(9, 6) },
      { kind: "end", finishReason: "tool_calls", usage: usage(9, 6), messageId: "msg_args" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      messages: [{ role: "user", content: "Look it up" }],
      tools: [{ name: "lookup", input_schema: { type: "object" } }],
    });

    const buffered = await post(app, "/v1/messages", payload(false));
    const streamed = await post(app, "/v1/messages", payload(true));
    expect(buffered.statusCode).toBe(200);
    expect(streamed.statusCode).toBe(200);

    const bufferedBody = JSON.parse(buffered.body) as AnthropicResponseBody;
    expect(bufferedBody.content).toEqual([{ type: "tool_use", id: "toolu_arr", name: "lookup", input: {} }]);

    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const inputDelta = payloads.find((frame) => frame.delta?.type === "input_json_delta");
    expect(inputDelta?.delta?.partial_json).toBe("{}");
  });

  it("emits an SSE error frame for a mid-stream failure", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_err",
        messageId: "msg_err",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "error", error: ApiError.unavailable("Model is unavailable.") },
    ];
    const { app } = await serverWith({ script: () => events });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 8,
      stream: true,
      messages: [{ role: "user", content: "hi" }],
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSse(response.body);
    expect(frames.at(-1)?.event).toBe("error");
    const payload = JSON.parse(frames.at(-1)?.data ?? "{}") as AnthropicErrorBody;
    expect(payload.type).toBe("error");
    expect(payload.error.type).toBe("overloaded_error");
    expect(payload.error.message).toBe("Model is unavailable.");
  });
});

describe("POST /v1/messages/count_tokens", () => {
  it("returns a positive estimate and marks it as approximate", async () => {
    const { app } = await serverWith();

    const response = await post(app, "/v1/messages/count_tokens", {
      model: MODEL,
      system: "You are a helpful assistant.",
      messages: [{ role: "user", content: "Hello there, please count my tokens." }],
      tools: [
        {
          name: "lookup",
          description: "Look something up",
          input_schema: { type: "object", properties: { q: { type: "string" } } },
        },
      ],
    });

    expect(response.statusCode).toBe(200);
    const body = JSON.parse(response.body) as { input_tokens: number; x_opencode: Record<string, unknown> };
    expect(Number.isInteger(body.input_tokens)).toBe(true);
    expect(body.input_tokens).toBeGreaterThan(0);
    expect(body.x_opencode).toEqual({ estimated: true, method: "chars/4" });
  });

  it("does not require max_tokens", async () => {
    const { app } = await serverWith();

    const response = await post(app, "/v1/messages/count_tokens", {
      model: MODEL,
      messages: [{ role: "user", content: "hi" }],
    });

    expect(response.statusCode).toBe(200);
  });

  it("returns 404 for an unknown model", async () => {
    const { app } = await serverWith();

    const response = await post(app, "/v1/messages/count_tokens", {
      model: "not-a-model",
      messages: [{ role: "user", content: "hi" }],
    });

    expect(response.statusCode).toBe(404);
    const error = JSON.parse(response.body) as AnthropicErrorBody;
    expect(error.error.type).toBe("not_found_error");
  });
});
