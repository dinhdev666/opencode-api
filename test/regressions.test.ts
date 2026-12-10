/**
 * Regression tests for behaviours found during live verification against the
 * OpenCode CLI (see docs/ARCHITECTURE.md sections 2 and 6).
 */
import { describe, expect, it } from "vitest";
import { spawnSync } from "node:child_process";
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync } from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { canonicalPath } from "../src/auth.js";
import { ApiError } from "../src/errors.js";
import { MAX_RATE_LIMIT_BUCKETS, TokenBucketLimiter } from "../src/http/rateLimit.js";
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

  it("falls back to the current second when upstream reports no release time", async () => {
    // `time.released: 0` means "upstream did not say": the adapter must answer the
    // request time, not the epoch. Asserted as a range so the test does not depend
    // on where the clock is when it runs; the default fixture pins a release time
    // precisely so that comparing two renders of it stays deterministic.
    const before = Math.floor(Date.now() / 1000);
    const ctx = createTestContext({ models: modelWithReleased(0) });
    const app = await buildServer(ctx);
    const response = await app.inject({ method: "GET", url: "/v1/models", headers: AUTH });
    const after = Math.floor(Date.now() / 1000);
    const body = response.json() as { data: Array<{ created: number }> };
    expect(body.data[0]?.created).toBeGreaterThanOrEqual(before);
    expect(body.data[0]?.created).toBeLessThanOrEqual(after);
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

  it("keeps the reasoning field of each built server independent", async () => {
    const script = (): CompletionEvent[] => [
      { kind: "start", sessionId: "s", messageId: "m", model: "opencode/deepseek-v4.1-flash-free", reusedSession: false, reasoningEnabled: true },
      { kind: "reasoning_delta", text: "thinking", ordinal: 0 },
      { kind: "text_delta", text: "answer", ordinal: 0 },
      { kind: "end", finishReason: "stop", usage: { inputTokens: 1, outputTokens: 1, reasoningTokens: 1, cacheReadTokens: 0, cacheWriteTokens: 0, totalTokens: 3 }, messageId: "m" },
    ];
    const payload = {
      model: "opencode/deepseek-v4.1-flash-free",
      messages: [{ role: "user", content: "hi" }],
      reasoning_effort: "high",
    };

    // The second registration used to overwrite a module-level flag, changing
    // the output of the first server.
    const plain = await buildServer(createTestContext({ script }));
    const both = await buildServer(createTestContext({ config: { reasoningField: "both" }, script }));

    const plainMessage = (
      (await plain.inject({ method: "POST", url: "/v1/chat/completions", headers: AUTH, payload })).json() as {
        choices: Array<{ message: Record<string, unknown> }>;
      }
    ).choices[0]?.message;
    const bothMessage = (
      (await both.inject({ method: "POST", url: "/v1/chat/completions", headers: AUTH, payload })).json() as {
        choices: Array<{ message: Record<string, unknown> }>;
      }
    ).choices[0]?.message;

    expect(plainMessage?.["reasoning_content"]).toBe("thinking");
    expect(plainMessage?.["reasoning"]).toBeUndefined();
    expect(bothMessage?.["reasoning_content"]).toBe("thinking");
    expect(bothMessage?.["reasoning"]).toBe("thinking");

    await plain.close();
    await both.close();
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
    // `input_tokens` is the whole prompt, and the cache buckets are a subset of
    // it (`input_tokens_details.cached_tokens`) rather than additional to it.
    expect(usage["input_tokens"]).toBe(12);
    expect((usage["input_tokens_details"] as Record<string, unknown>)["cached_tokens"]).toBe(2);
    // OpenAI semantics: reasoning tokens are a subset of output tokens.
    expect(usage["output_tokens"]).toBe(8);
    expect(usage["total_tokens"]).toBe(20);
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
    expect(deltas.map((delta) => delta["type"])).toEqual(["thinking_delta", "signature_delta", "text_delta", "input_json_delta"]);
    const messageDelta = frames.find((frame) => frame.event === "message_delta");
    expect((messageDelta?.json["delta"] as Record<string, unknown>)["stop_reason"]).toBe("tool_use");
    await app.close();
  });
});

describe("request correlation id", () => {
  it("echoes a caller-supplied x-request-id on a JSON response", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "GET",
      url: "/v1/models",
      headers: { ...AUTH, "x-request-id": "trace-42" },
    });
    expect(response.statusCode).toBe(200);
    expect(response.headers["x-request-id"]).toBe("trace-42");
    await app.close();
  });

  it("echoes the request id on a streamed response", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: { ...AUTH, "x-request-id": "trace-stream" },
      payload: { model: MODEL, stream: true, messages: [{ role: "user", content: "hi" }] },
    });
    expect(response.statusCode).toBe(200);
    expect(response.headers["x-request-id"]).toBe("trace-stream");
    await app.close();
  });

  it("replaces an unsafe request id instead of echoing it", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "GET",
      url: "/v1/models",
      headers: { ...AUTH, "x-request-id": "bad value with spaces" },
    });
    expect(response.headers["x-request-id"]).not.toBe("bad value with spaces");
    expect(response.headers["x-request-id"]).toMatch(/^[A-Za-z0-9._:-]{1,128}$/);
    await app.close();
  });
});

describe("streaming response headers", () => {
  it("keeps the CORS headers a hook set on a streamed response", async () => {
    const ctx = createTestContext({ config: { corsOrigins: ["*"] } });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: { ...AUTH, origin: "https://app.example" },
      payload: { model: MODEL, stream: true, messages: [{ role: "user", content: "hi" }] },
    });

    expect(response.statusCode).toBe(200);
    expect(response.headers["content-type"]).toContain("text/event-stream");
    // The SSE writer hijacks the reply; headers set by the CORS hook must still
    // be part of the response head the browser sees.
    expect(response.headers["access-control-allow-origin"]).toBe("*");
    expect(response.headers["vary"]).toBe("origin");
    await app.close();
  });
});

describe("responses media cancellation", () => {
  it("cancels a media download when the client disconnects", async () => {
    // A media server that streams a body and never finishes it: the only way the
    // connection closes is the gateway aborting the fetch.
    let markRequested: () => void = () => undefined;
    const requested = new Promise<void>((resolve) => {
      markRequested = resolve;
    });
    let markClosed: () => void = () => undefined;
    const closed = new Promise<void>((resolve) => {
      markClosed = resolve;
    });
    let closedSeen = false;

    const media = http.createServer((_mediaRequest, mediaResponse) => {
      mediaResponse.writeHead(200, { "content-type": "image/png" });
      mediaResponse.write(Buffer.from([0x89, 0x50, 0x4e, 0x47]));
      mediaResponse.on("close", () => {
        closedSeen = true;
        markClosed();
      });
      markRequested();
    });
    await new Promise<void>((resolve) => media.listen(0, "127.0.0.1", resolve));
    const mediaUrl = `http://127.0.0.1:${(media.address() as AddressInfo).port}/stream.png`;

    const ctx = createTestContext({
      config: { allowRemoteMediaUrls: true, allowPrivateMediaUrls: true, mediaFetchTimeoutMs: 30_000 },
    });
    const app = await buildServer(ctx);
    await app.listen({ host: "127.0.0.1", port: 0 });
    const gatewayPort = (app.server.address() as AddressInfo).port;

    const request = http.request({
      host: "127.0.0.1",
      port: gatewayPort,
      path: "/v1/responses",
      method: "POST",
      headers: { ...AUTH, "content-type": "application/json" },
    });
    request.on("error", () => undefined);
    request.end(
      JSON.stringify({
        model: MODEL,
        input: [
          {
            role: "user",
            content: [
              { type: "input_text", text: "look" },
              { type: "input_file", file_url: mediaUrl },
            ],
          },
        ],
      }),
    );

    await requested;
    request.destroy();
    await Promise.race([closed, new Promise((resolve) => setTimeout(resolve, 5_000))]);
    expect(closedSeen).toBe(true);

    await app.close();
    media.closeAllConnections();
    await new Promise<void>((resolve) => media.close(() => resolve()));
  });
});

describe("stream accounting", () => {
  /** The gauge must be back to zero after every streaming surface settles. */
  async function activeStreamsAfter(
    url: string,
    payload: Record<string, unknown>,
  ): Promise<Array<{ value: number }>> {
    const ctx = createTestContext({
      script: () => [
        { kind: "start", sessionId: "s", messageId: "m", model: MODEL, reusedSession: false, reasoningEnabled: false },
        { kind: "error", error: new ApiError(502, "upstream_error", "boom") },
      ],
    });
    const app = await buildServer(ctx);

    const response = await app.inject({ method: "POST", url, headers: AUTH, payload });
    expect(response.statusCode).toBe(200);

    const values = (await ctx.metrics.activeStreams.get()).values;
    await app.close();
    return values;
  }

  it("leaves no active stream behind after a streamed responses request", async () => {
    const values = await activeStreamsAfter("/v1/responses", { model: MODEL, input: "go", stream: true });
    expect(values.every((entry) => entry.value === 0)).toBe(true);
  });

  it("leaves no active stream behind after a streamed chat request", async () => {
    const values = await activeStreamsAfter("/v1/chat/completions", {
      model: MODEL,
      messages: [{ role: "user", content: "go" }],
      stream: true,
    });
    expect(values.every((entry) => entry.value === 0)).toBe(true);
  });

  it("leaves no active stream behind after a streamed legacy completions request", async () => {
    const values = await activeStreamsAfter("/v1/completions", { model: MODEL, prompt: "go", stream: true });
    expect(values.every((entry) => entry.value === 0)).toBe(true);
  });

  it("leaves no active stream behind after a streamed anthropic request", async () => {
    const values = await activeStreamsAfter("/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      messages: [{ role: "user", content: "go" }],
      stream: true,
    });
    expect(values.every((entry) => entry.value === 0)).toBe(true);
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
    // Public DNS names that merely start with an IPv6 prefix are not addresses.
    expect(isPrivateHost("fdic.gov")).toBe(false);
    expect(isPrivateHost("fcbank.com")).toBe(false);
    expect(isPrivateHost("feb.example.com")).toBe(false);
    // Site-local, multicast, NAT64, 6to4 and IPv4-compatible literals are private.
    expect(isPrivateHost(new URL("http://[fec0::1]/x").hostname)).toBe(true);
    expect(isPrivateHost(new URL("http://[ff02::1]/x").hostname)).toBe(true);
    expect(isPrivateHost(new URL("http://[64:ff9b::7f00:1]/x").hostname)).toBe(true);
    expect(isPrivateHost(new URL("http://[2002:7f00:1::]/x").hostname)).toBe(true);
    expect(isPrivateHost(new URL("http://[::127.0.0.1]/x").hostname)).toBe(true);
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

  it("accepts only the three documented credential transports", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const documented = [
        { authorization: "Bearer test-key" },
        { authorization: `Basic ${Buffer.from("test-key:").toString("base64")}` },
        { "x-api-key": "test-key" },
      ];
      for (const headers of documented) {
        const response = await app.inject({ method: "GET", url: "/v1/models", headers });
        expect(response.statusCode, JSON.stringify(headers)).toBe(200);
      }
    } finally {
      await app.close();
    }
  });

  it("rejects an Authorization header with no scheme", async () => {
    // The whole header used to be treated as the key when it contained no space,
    // so a completely different scheme (`Negotiate...`) was reinterpreted as a
    // credential and `Authorization: <key>` was an undocumented fourth transport.
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      for (const value of ["test-key", "NegotiateToken", "Bearer"]) {
        const response = await app.inject({ method: "GET", url: "/v1/models", headers: { authorization: value } });
        expect(response.statusCode, value).toBe(401);
      }
    } finally {
      await app.close();
    }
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

describe("HTTP metrics label cardinality", () => {
  it("labels unmatched requests with a bounded sentinel instead of the raw URL", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    // Unauthenticated callers can choose any path; prom-client keeps one series
    // per label set forever, so the raw path must never become a label.
    await app.inject({ method: "GET", url: "/random-path-abc-123" });
    await app.inject({ method: "GET", url: "/another-path-zzz-456" });
    await app.close();

    const exposition = await ctx.metrics.registry.metrics();
    expect(exposition).toContain('route="unmatched"');
    expect(exposition).not.toContain("random-path-abc-123");
    expect(exposition).not.toContain("another-path-zzz-456");
  });
});

describe("P-01 request bodies are not parsed before authentication", () => {
  const oversized = (): string =>
    JSON.stringify({ model: MODEL, messages: [{ role: "user", content: "x".repeat(4_096) }] });

  it("answers an unauthenticated oversized POST with 401 instead of 413", async () => {
    const ctx = createTestContext({ config: { bodyLimitBytes: 1_024 } });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { "content-type": "application/json" },
        payload: oversized(),
      });
      // The body limit is a parser option, so a 413 here would mean the gateway
      // buffered a body for a caller that never presented a credential.
      expect(response.statusCode).toBe(401);
    } finally {
      await app.close();
    }
  });

  it("answers unauthenticated malformed JSON with 401 instead of 400", async () => {
    const ctx = createTestContext({ config: { bodyLimitBytes: 1_024 } });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { "content-type": "application/json" },
        payload: '{"model":',
      });
      // Reaching the parser would mean the JSON error is visible without a key.
      expect(response.statusCode).toBe(401);
    } finally {
      await app.close();
    }
  });

  it("still enforces the body limit for an authenticated caller", async () => {
    const ctx = createTestContext({ config: { bodyLimitBytes: 1_024 } });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "content-type": "application/json" },
        payload: oversized(),
      });
      expect(response.statusCode).toBe(413);
    } finally {
      await app.close();
    }
  });

  it("lets an authenticated caller reach the handler", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: { model: MODEL, messages: [{ role: "user", content: "hi" }] },
      });
      expect(response.statusCode).toBe(200);
      expect((response.json() as { choices: unknown[] }).choices).toHaveLength(1);
    } finally {
      await app.close();
    }
  });
});

describe("P-02 rate-limit buckets for credential-less callers", () => {
  it("does not share one bucket between two client addresses", async () => {
    const ctx = createTestContext({ config: { allowNoAuth: true, rateLimitRpm: 1, rateLimitBurst: 1 } });
    const app = await buildServer(ctx);
    try {
      const first = await app.inject({ method: "GET", url: "/v1/models", remoteAddress: "198.51.100.10" });
      expect(first.statusCode).toBe(200);

      // The same bucket for both addresses would answer 429 here.
      const second = await app.inject({ method: "GET", url: "/v1/models", remoteAddress: "198.51.100.20" });
      expect(second.statusCode).toBe(200);

      const exhausted = await app.inject({ method: "GET", url: "/v1/models", remoteAddress: "198.51.100.10" });
      expect(exhausted.statusCode).toBe(429);
      expect((exhausted.json() as { error: { type: string } }).error.type).toBe("rate_limit_error");

      // A fresh address must not inherit another address' rejection...
      const fresh = await app.inject({ method: "GET", url: "/v1/models", remoteAddress: "198.51.100.30" });
      expect(fresh.statusCode).toBe(200);

      // ...and the second address keeps its own spent budget.
      const spent = await app.inject({ method: "GET", url: "/v1/models", remoteAddress: "198.51.100.20" });
      expect(spent.statusCode).toBe(429);
    } finally {
      await app.close();
    }
  });

  it("keeps the bucket map bounded when the key space rotates", () => {
    const limiter = new TokenBucketLimiter({ rpm: 60, burst: 1 });
    for (let index = 0; index < MAX_RATE_LIMIT_BUCKETS + 25; index += 1) {
      limiter.take(`ip:198.51.100.${index}`);
    }
    expect(limiter.size).toBe(MAX_RATE_LIMIT_BUCKETS);
  });

  it("drops the oldest bucket when the cap is reached", () => {
    const limiter = new TokenBucketLimiter({ rpm: 60, burst: 1, maxBuckets: 2 });
    limiter.take("ip:a");
    limiter.take("ip:b");
    limiter.take("ip:c");

    expect(limiter.size).toBe(2);
    // `ip:a` was evicted; `ip:c` is the newest and still limited.
    expect(limiter.take("ip:c")).toBeDefined();
    expect(limiter.take("ip:b")).toBeDefined();
  });
});

describe("P-03 public-path canonicalisation", () => {
  it("canonicalises the path used for public-path checks", () => {
    expect(canonicalPath("/metrics/")).toBe("/metrics");
    expect(canonicalPath("//metrics")).toBe("/metrics");
    expect(canonicalPath("/health//")).toBe("/health");
    expect(canonicalPath("/v1/models?refresh=1")).toBe("/v1/models");
    expect(canonicalPath("/")).toBe("/");
    expect(canonicalPath("//")).toBe("/");
    expect(canonicalPath("")).toBe("/");
  });

  it("treats differently spelled public paths as public", async () => {
    const ctx = createTestContext({ config: { metricsEnabled: true, metricsPublic: true } });
    const app = await buildServer(ctx);
    try {
      const canonical = await app.inject({ method: "GET", url: "/metrics" });
      expect(canonical.statusCode).toBe(200);

      for (const url of ["/metrics/", "/health/", "//metrics"]) {
        const response = await app.inject({ method: "GET", url });
        // Not 401 and not 200: the auth decision is canonical, while the router
        // itself still does not match these spellings. Answering 401 here would
        // fingerprint whether `/metrics` is public.
        expect(response.statusCode).toBe(404);
      }
    } finally {
      await app.close();
    }
  });
});

/** Normalise one `GET  /v1/models/{id}` index entry to `GET /v1/models/:id`. */
function indexEntry(entry: string): string {
  const [method = "", path = ""] = entry.trim().split(/\s+/);
  // The index spells a parameter with braces (`{id}`); Fastify's route table and
  // `printRoutes` use the colon form. Normalize every placeholder rather than
  // just `id`, so a new parameterized route cannot fail this comparison on its
  // name alone.
  return `${method} ${path.replace(/\{([A-Za-z0-9_]+)\}/g, ":$1")}`;
}

/**
 * Every route the finished server registers, as `METHOD /path`.
 *
 * `printRoutes({ commonPrefix: false })` prints one node per line with a
 * four-column indent per tree level and the methods in trailing parentheses;
 * the path is rebuilt by concatenating the segments down to that level.
 */
function registeredRoutes(app: Awaited<ReturnType<typeof buildServer>>): Set<string> {
  const routes = new Set<string>();
  const segments: string[] = [];
  for (const line of app.printRoutes({ commonPrefix: false }).split("\n")) {
    const connector = line.search(/(?:├── |└── )/);
    if (connector < 0) continue;
    const parsed = /^(.+) \(([A-Z, ]+)\)$/.exec(line.slice(connector + 4));
    if (parsed === null) continue;
    const depth = connector / 4;
    segments.length = depth;
    // `printRoutes` labels a wildcard node with a bare `*`, losing the `/` the
    // registered route path has in front of it.
    segments[depth] = parsed[1] === "*" ? "/*" : (parsed[1] ?? "");
    const path = depth === 0 ? "/" : `/${segments.slice(1).join("")}`;
    for (const method of (parsed[2] ?? "").split(", ")) {
      // Fastify exposes a HEAD route next to every GET; it is not in the index.
      if (method === "HEAD") continue;
      routes.add(`${method} ${path}`);
    }
  }
  return routes;
}

describe("P-14 GET / route index", () => {
  it("lists exactly the routes the server registers", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      await app.ready();
      const body = (await app.inject({ method: "GET", url: "/" })).json() as { endpoints: string[] };
      const listed = body.endpoints.map(indexEntry).sort();

      const registered = registeredRoutes(app);
      // The index is served by `GET /` itself and therefore does not list it.
      registered.delete("GET /");

      expect(listed).toEqual([...registered].sort());
    } finally {
      await app.close();
    }
  });
});

describe("SEC-10 a numeric trust-proxy hop count really takes effect", () => {
  it("derives the client address from x-forwarded-for when one hop is trusted", async () => {
    // Fastify's option parser ignores a numeric `trustProxy`, so a hop count has
    // to be compiled into the function form. Before that, `trustProxy: 1` trusted
    // nothing and every caller shared the socket address.
    const ctx = createTestContext({
      config: { allowNoAuth: true, rateLimitRpm: 1, rateLimitBurst: 1, trustProxy: 1 },
    });
    const app = await buildServer(ctx);
    try {
      const call = (forwarded: string) =>
        app.inject({
          method: "GET",
          url: "/v1/models",
          headers: { "x-forwarded-for": forwarded },
          remoteAddress: "203.0.113.9",
        });

      expect((await call("1.1.1.1")).statusCode).toBe(200);
      // The same forwarded address is the same bucket, even from another socket.
      expect((await call("1.1.1.1")).statusCode).toBe(429);
      // A different forwarded address is a different bucket, which proves the
      // hop count reached Fastify instead of being dropped.
      expect((await call("2.2.2.2")).statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });
});

describe("SEC-15 pnpm setup writes an owner-only .env", () => {
  // `mode` is ignored on Windows, where the concept does not apply; the script
  // still has to succeed there.
  it.skipIf(process.platform === "win32")("creates .env with mode 0600", () => {
    const root = mkdtempSync(path.join(tmpdir(), "opencode-api-setup-"));
    try {
      mkdirSync(path.join(root, "scripts"), { recursive: true });
      cpSync(path.join(process.cwd(), "scripts", "init-env.mjs"), path.join(root, "scripts", "init-env.mjs"));
      cpSync(path.join(process.cwd(), ".env.example"), path.join(root, ".env.example"));

      const result = spawnSync(process.execPath, [path.join(root, "scripts", "init-env.mjs"), "--random"], {
        cwd: root,
        stdio: "ignore",
      });
      expect(result.status).toBe(0);

      const envPath = path.join(root, ".env");
      expect(statSync(envPath).mode & 0o777).toBe(0o600);
      // A generated key replaced the published default.
      expect(readFileSync(envPath, "utf8")).toMatch(/^OPENCODE_API_KEYS=(?!sk-dummy-123)\S+$/m);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});