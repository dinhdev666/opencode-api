/**
 * Regression tests for behaviours found during live verification against the
 * OpenCode CLI (see docs/ARCHITECTURE.md sections 2 and 6).
 */
import { describe, expect, it } from "vitest";
import { ApiError } from "../src/errors.js";
import { isPrivateHost } from "../src/media/resolve.js";
import { buildServer } from "../src/server.js";
import type { CompletionEvent, InternalRequest } from "../src/types/internal.js";
import type { OpencodeModelInfo } from "../src/types/opencode.js";
import { createTestContext, defaultModels, parseSseJson } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const ANTHROPIC_AUTH = { ...AUTH, "anthropic-version": "2023-06-01" };
const MODEL = "opencode/deepseek-v4.1-flash-free";

/**
 * A scripted turn with reasoning and one bridged tool call.
 *
 * The scripted runner bypasses `runCompletion`, so these tests exercise the
 * surface adapters deterministically even when the upstream free tier is
 * rate limited.
 */
function reasoningAndToolScript(request: InternalRequest): CompletionEvent[] {
  return [
    { kind: "start", sessionId: "ses_test", messageId: "msg_test", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: true },
    { kind: "reasoning_delta", text: "Checking the weather.", ordinal: 0 },
    { kind: "text_delta", text: "Let me look that up.", ordinal: 0 },
    { kind: "tool_calls", calls: [{ id: "call_1", name: "get_weather", arguments: '{"city":"Hanoi"}' }] },
    {
      kind: "end",
      finishReason: "tool_calls",
      usage: { inputTokens: 10, outputTokens: 5, reasoningTokens: 3, cacheReadTokens: 2, cacheWriteTokens: 0, totalTokens: 18 },
      messageId: "msg_test",
    },
  ];
}

function modelWithReleased(released: number): OpencodeModelInfo[] {
  const base = defaultModels()[0] as OpencodeModelInfo;
  return [{ ...base, time: { released } }];
}

describe("GET /v1/models timestamps", () => {
  it("converts OpenCode's millisecond `time.released` into OpenAI's seconds", async () => {
    // Verified upstream value for opencode/deepseek-v4.1-flash-free.
    const ctx = createTestContext({ models: modelWithReleased(1_792_195_200_000) });
    const app = await buildServer(ctx);
    const response = await app.inject({ method: "GET", url: "/v1/models", headers: AUTH });
    const body = response.json() as { data: Array<{ created: number }> };
    expect(body.data[0]?.created).toBe(1_792_195_200);
    await app.close();
  });

  it("passes through a value that is already in seconds", async () => {
    const ctx = createTestContext({ models: modelWithReleased(1_700_000_000) });
    const app = await buildServer(ctx);
    const response = await app.inject({ method: "GET", url: "/v1/models", headers: AUTH });
    const body = response.json() as { data: Array<{ created: number }> };
    expect(body.data[0]?.created).toBe(1_700_000_000);
    await app.close();
  });
});

describe("unknown model handling", () => {
  it("rejects an unknown model on /v1/responses with 404 before streaming", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: "opencode/missing", input: "hi", stream: true },
    });
    expect(response.statusCode).toBe(404);
    expect(response.headers["content-type"]).toContain("application/json");
    await app.close();
  });

  it("rejects an unknown model on /v1/chat/completions with 404 before streaming", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: "opencode/missing", messages: [{ role: "user", content: "hi" }], stream: true },
    });
    expect(response.statusCode).toBe(404);
    await app.close();
  });

  it("rejects an unknown model on /v1/messages with 404 before streaming", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/messages",
      headers: { ...AUTH, "anthropic-version": "2023-06-01" },
      payload: { model: "opencode/missing", max_tokens: 16, messages: [{ role: "user", content: "hi" }], stream: true },
    });
    expect(response.statusCode).toBe(404);
    expect((response.json() as { type: string }).type).toBe("error");
    await app.close();
  });
});

describe("reasoning field configuration", () => {
  it("uses reasoning_content by default", async () => {
    const ctx = createTestContext({
      script: () => [
        { kind: "start", sessionId: "s", messageId: "m", model: "opencode/deepseek-v4.1-flash-free", reusedSession: false, reasoningEnabled: true },
        { kind: "text_delta", text: "answer", ordinal: 0 },
        { kind: "reasoning_delta", text: "thinking", ordinal: 0 },
        { kind: "end", finishReason: "stop", usage: { inputTokens: 1, outputTokens: 1, reasoningTokens: 1, cacheReadTokens: 0, cacheWriteTokens: 0, totalTokens: 3 }, messageId: "m" },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        messages: [{ role: "user", content: "hi" }],
        reasoning_effort: "high",
      },
    });
    const message = (response.json() as { choices: Array<{ message: Record<string, unknown> }> }).choices[0]?.message;
    expect(message?.["reasoning_content"]).toBe("thinking");
    expect(message?.["reasoning"]).toBeUndefined();
    await app.close();
  });

  it("adds the reasoning alias when configured", async () => {
    const ctx = createTestContext({
      config: { reasoningField: "both" },
      script: () => [
        { kind: "start", sessionId: "s", messageId: "m", model: "opencode/deepseek-v4.1-flash-free", reusedSession: false, reasoningEnabled: true },
        { kind: "text_delta", text: "answer", ordinal: 0 },
        { kind: "reasoning_delta", text: "thinking", ordinal: 0 },
        { kind: "end", finishReason: "stop", usage: { inputTokens: 1, outputTokens: 1, reasoningTokens: 1, cacheReadTokens: 0, cacheWriteTokens: 0, totalTokens: 3 }, messageId: "m" },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        messages: [{ role: "user", content: "hi" }],
        reasoning_effort: "high",
      },
    });
    const message = (response.json() as { choices: Array<{ message: Record<string, unknown> }> }).choices[0]?.message;
    expect(message?.["reasoning_content"]).toBe("thinking");
    expect(message?.["reasoning"]).toBe("thinking");
    await app.close();
  });

  it("streams tool calls as complete argument chunks with finish_reason tool_calls", async () => {
    const ctx = createTestContext({
      script: () => [
        { kind: "start", sessionId: "s", messageId: "m", model: "opencode/deepseek-v4.1-flash-free", reusedSession: false, reasoningEnabled: false },
        { kind: "text_delta", text: "checking", ordinal: 0 },
        { kind: "tool_calls", calls: [{ id: "call_1", name: "get_weather", arguments: '{"city":"Hanoi"}' }] },
        { kind: "end", finishReason: "tool_calls", usage: { inputTokens: 1, outputTokens: 1, reasoningTokens: 0, cacheReadTokens: 0, cacheWriteTokens: 0, totalTokens: 2 }, messageId: "m" },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: "opencode/deepseek-v4.1-flash-free",
        messages: [{ role: "user", content: "weather?" }],
        tools: [{ type: "function", function: { name: "get_weather", parameters: { type: "object" } } }],
        stream: true,
      },
    });
    const frames = parseSseJson<{ choices: Array<{ delta: Record<string, unknown>; finish_reason: string | null }> }>(
      response.body,
    );
    const toolFrame = frames.find((frame) => Array.isArray(frame.json.choices[0]?.delta?.["tool_calls"]));
    expect(toolFrame?.json.choices[0]?.delta["tool_calls"]).toEqual([
      { index: 0, id: "call_1", type: "function", function: { name: "get_weather", arguments: '{"city":"Hanoi"}' } },
    ]);
    const finish = frames.map((frame) => frame.json.choices[0]?.finish_reason).find((value) => value);
    expect(finish).toBe("tool_calls");
    await app.close();
  });
});

describe("OpenAI responses surface (scripted)", () => {
  it("returns a complete response object with a function_call item", async () => {
    const ctx = createTestContext({ script: reasoningAndToolScript });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: MODEL,
        input: "Weather in Hanoi?",
        instructions: "Be concise.",
        tools: [{ type: "function", name: "get_weather", parameters: { type: "object" } }],
      },
    });
    expect(response.statusCode).toBe(200);
    const body = response.json() as Record<string, unknown>;
    expect(body["object"]).toBe("response");
    expect(body["status"]).toBe("completed");
    expect(body["model"]).toBe(MODEL);
    const output = body["output"] as Array<Record<string, unknown>>;
    expect(output.some((item) => item["type"] === "reasoning")).toBe(true);
    const message = output.find((item) => item["type"] === "message");
    expect(message?.["role"]).toBe("assistant");
    const call = output.find((item) => item["type"] === "function_call");
    expect(call?.["name"]).toBe("get_weather");
    expect(call?.["arguments"]).toBe('{"city":"Hanoi"}');
    expect(call?.["call_id"]).toBe("call_1");
    const usage = body["usage"] as Record<string, unknown>;
    expect(usage["input_tokens"]).toBe(10);
    expect(usage["output_tokens"]).toBe(5);
    await app.close();
  });

  it("streams the typed event sequence", async () => {
    const ctx = createTestContext({ script: reasoningAndToolScript });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: MODEL, input: "Weather?", stream: true, tools: [{ type: "function", name: "get_weather" }] },
    });
    expect(response.statusCode).toBe(200);
    const frames = response.body
      .split("\n\n")
      .filter((block) => block.startsWith("event:"))
      .map((block) => {
        const event = /^event: (.+)$/m.exec(block)?.[1];
        const data = block
          .split("\n")
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).trim())
          .join("");
        return { event, json: JSON.parse(data) as Record<string, unknown> };
      });

    const names = frames.map((frame) => frame.event);
    expect(names[0]).toBe("response.created");
    expect(names.at(-1)).toBe("response.completed");
    expect(names).toContain("response.output_text.delta");
    expect(names).toContain("response.function_call_arguments.done");
    const sequence = frames.map((frame) => frame.json["sequence_number"] as number);
    expect(sequence).toEqual([...sequence].sort((a, b) => a - b));
    expect(new Set(sequence).size).toBe(sequence.length);
    const completed = frames.at(-1)?.json["response"] as Record<string, unknown>;
    expect(completed["status"]).toBe("completed");
    await app.close();
  });

  it("marks a truncated response as incomplete", async () => {
    const ctx = createTestContext({
      script: (request) => [
        { kind: "start", sessionId: "s", messageId: "m", model: request.model, reusedSession: false, reasoningEnabled: false },
        { kind: "text_delta", text: "partial", ordinal: 0 },
        { kind: "end", finishReason: "length", usage: { inputTokens: 1, outputTokens: 1, reasoningTokens: 0, cacheReadTokens: 0, cacheWriteTokens: 0, totalTokens: 2 }, messageId: "m" },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: MODEL, input: "long story" },
    });
    const body = response.json() as Record<string, unknown>;
    expect(body["status"]).toBe("incomplete");
    expect(body["incomplete_details"]).toEqual({ reason: "max_output_tokens" });
    await app.close();
  });
});

describe("Anthropic messages surface (scripted)", () => {
  it("returns thinking and tool_use blocks with stop_reason tool_use", async () => {
    const ctx = createTestContext({ script: reasoningAndToolScript });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/messages",
      headers: ANTHROPIC_AUTH,
      payload: {
        model: MODEL,
        max_tokens: 256,
        thinking: { type: "enabled", budget_tokens: 4_000 },
        tools: [{ name: "get_weather", description: "weather", input_schema: { type: "object" } }],
        messages: [{ role: "user", content: "Weather in Hanoi?" }],
      },
    });
    expect(response.statusCode).toBe(200);
    const body = response.json() as { type: string; content: Array<Record<string, unknown>>; stop_reason: string; usage: Record<string, number> };
    expect(body.type).toBe("message");
    const thinking = body.content.find((block) => block["type"] === "thinking");
    expect(thinking?.["thinking"]).toBe("Checking the weather.");
    expect(typeof thinking?.["signature"]).toBe("string");
    const toolUse = body.content.find((block) => block["type"] === "tool_use");
    expect(toolUse?.["name"]).toBe("get_weather");
    expect(toolUse?.["input"]).toEqual({ city: "Hanoi" });
    expect(toolUse?.["id"]).toBe("call_1");
    expect(body.stop_reason).toBe("tool_use");
    expect(body.usage["cache_read_input_tokens"]).toBe(2);
    await app.close();
  });

  it("streams thinking, text and tool_use blocks with incrementing indexes", async () => {
    const ctx = createTestContext({ script: reasoningAndToolScript });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/messages",
      headers: ANTHROPIC_AUTH,
      payload: {
        model: MODEL,
        max_tokens: 256,
        stream: true,
        thinking: { type: "enabled", budget_tokens: 4_000 },
        tools: [{ name: "get_weather", input_schema: { type: "object" } }],
        messages: [{ role: "user", content: "Weather?" }],
      },
    });
    expect(response.statusCode).toBe(200);
    const frames = response.body
      .split("\n\n")
      .filter((block) => block.startsWith("event:"))
      .map((block) => {
        const event = /^event: (.+)$/m.exec(block)?.[1] as string;
        const data = block
          .split("\n")
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).trim())
          .join("");
        return { event, json: JSON.parse(data) as Record<string, unknown> };
      });

    const names = frames.map((frame) => frame.event);
    expect(names[0]).toBe("message_start");
    expect(names.at(-1)).toBe("message_stop");
    const starts = frames.filter((frame) => frame.event === "content_block_start");
    expect(starts.map((frame) => frame.json["index"])).toEqual([0, 1, 2]);
    expect((starts[0]?.json["content_block"] as Record<string, unknown>)["type"]).toBe("thinking");
    expect((starts[1]?.json["content_block"] as Record<string, unknown>)["type"]).toBe("text");
    expect((starts[2]?.json["content_block"] as Record<string, unknown>)["type"]).toBe("tool_use");
    const deltas = frames.filter((frame) => frame.event === "content_block_delta").map((frame) => frame.json["delta"] as Record<string, unknown>);
    expect(deltas.map((delta) => delta["type"])).toEqual(["thinking_delta", "text_delta", "input_json_delta"]);
    const messageDelta = frames.find((frame) => frame.event === "message_delta");
    expect((messageDelta?.json["delta"] as Record<string, unknown>)["stop_reason"]).toBe("tool_use");
    await app.close();
  });
});

describe("framework error handling", () => {
  it("reports a Fastify 4xx with its own status instead of 500", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/admin/models/refresh",
      headers: { ...AUTH, "content-type": "application/x-www-form-urlencoded" },
      payload: "x=1",
    });
    expect(response.statusCode).toBeGreaterThanOrEqual(400);
    expect(response.statusCode).toBeLessThan(500);
    await app.close();
  });
});

describe("adversarial input handling", () => {
  it("classifies IPv6-mapped and reserved addresses as private", () => {
    // WHATWG URL normalises these to the bracketed hex form before we see them.
    expect(isPrivateHost(new URL("http://[::ffff:127.0.0.1]/x").hostname)).toBe(true);
    expect(isPrivateHost(new URL("http://[::ffff:169.254.169.254]/x").hostname)).toBe(true);
    expect(isPrivateHost(new URL("http://2130706433/x").hostname)).toBe(true);
    expect(isPrivateHost(new URL("http://0x7f.1/x").hostname)).toBe(true);
    expect(isPrivateHost(new URL("http://[::1]/x").hostname)).toBe(true);
    expect(isPrivateHost(new URL("http://[fd00::1]/x").hostname)).toBe(true);
    expect(isPrivateHost("metadata.google.internal")).toBe(true);
    expect(isPrivateHost("example.com")).toBe(false);
    expect(isPrivateHost(new URL("http://93.184.216.34/x").hostname)).toBe(false);
  });

  it("refuses to fetch a loopback attachment when private URLs are blocked", async () => {
    const ctx = createTestContext({
      config: { allowPrivateMediaUrls: false, allowRemoteMediaUrls: true },
      models: defaultModels(),
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [
          {
            role: "user",
            content: [
              { type: "text", text: "look" },
              { type: "image_url", image_url: { url: "http://[::ffff:127.0.0.1]:20123/secret" } },
            ],
          },
        ],
      },
    });
    expect(response.statusCode).toBe(400);
    expect((response.json() as { error: { code: string } }).error.code).toBe("private_media_blocked");
    await app.close();
  });

  it("rejects a malformed non-base64 data URI with 400 rather than 500", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [
          {
            role: "user",
            content: [
              { type: "text", text: "look" },
              { type: "image_url", image_url: { url: "data:text/plain,broken%ZZencoding" } },
            ],
          },
        ],
      },
    });
    expect(response.statusCode).toBe(400);
    expect((response.json() as { error: { code: string } }).error.code).toBe("invalid_attachment");
    await app.close();
  });

  it("does not accept an API key from the query string", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({ method: "GET", url: "/v1/models?api_key=test-key" });
    expect(response.statusCode).toBe(401);
    await app.close();
  });

  it("serves the discovery document without a key", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({ method: "GET", url: "/" });
    expect(response.statusCode).toBe(200);
    await app.close();
  });

  it("keeps streamed item ids identical to the final response output ids", async () => {
    const ctx = createTestContext({ script: reasoningAndToolScript });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: MODEL, input: "Weather?", stream: true, tools: [{ type: "function", name: "get_weather" }] },
    });

    const frames = response.body
      .split("\n\n")
      .filter((block) => block.startsWith("event:"))
      .map((block) => {
        const event = /^event: (.+)$/m.exec(block)?.[1] as string;
        const data = block
          .split("\n")
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).trim())
          .join("");
        return { event, json: JSON.parse(data) as Record<string, unknown> };
      });

    const announced = frames
      .filter((frame) => frame.event === "response.output_item.done")
      .map((frame) => (frame.json["item"] as { id: string }).id);
    const completed = frames.find((frame) => frame.event === "response.completed");
    const finalIds = ((completed?.json["response"] as { output: Array<{ id: string }> }).output ?? []).map((item) => item.id);

    expect(announced.length).toBeGreaterThan(0);
    expect(finalIds).toEqual(announced);
    await app.close();
  });

  it("carries a retry hint inside a mid-stream rate-limit error frame", async () => {
    const ctx = createTestContext({
      script: (request) => [
        { kind: "start", sessionId: "s", messageId: "m", model: request.model, reusedSession: false, reasoningEnabled: false },
        { kind: "error", error: new ApiError(429, "rate_limit_error", "quota", { code: "provider.free-limit", retryAfterMs: 30_000 }) },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "hi" }], stream: true },
    });
    const frames = parseSseJson<{ error?: unknown; retry_after_ms?: number }>(response.body);
    const errorFrame = frames.find((frame) => frame.json.error !== undefined);
    expect(errorFrame?.json.retry_after_ms).toBe(30_000);
    await app.close();
  });
});