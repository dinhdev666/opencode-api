/**
 * Regression tests for the adapter and orchestrator findings of the last
 * improvement round. Every test here fails without its fix.
 */
import { afterEach, describe, expect, it } from "vitest";
import { buildServer } from "../src/server.js";
import type { AppContext } from "../src/context.js";
import { ApiError } from "../src/errors.js";
import { EMPTY_USAGE, type CompletionEvent } from "../src/types/internal.js";
import { createTestContext, parseSseJson, testConfig } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/deepseek-v4.1-flash-free";
const PNG =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

afterEach(() => {
  delete process.env["OPENCODE_REASONING_FIELD"];
});

describe("A2: streamed chat adopts a consolidated reasoning summary", () => {
  it("emits reasoning_content for a turn that only reports reasoning_end", async () => {
    const ctx = createTestContext({
      script: () => [
        { kind: "start", sessionId: "ses_1", messageId: "msg_1", model: MODEL, agent: "build", reasoningEnabled: true, reusedSession: false },
        { kind: "reasoning_end", text: "weighing the options", ordinal: 0 },
        { kind: "text_delta", text: "Answer", ordinal: 0 },
        { kind: "end", finishReason: "stop", usage: { ...EMPTY_USAGE, inputTokens: 1, outputTokens: 1, totalTokens: 2 }, messageId: "msg_1" },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "hi" }], stream: true },
    });

    const reasoning = parseSseJson<{ choices: Array<{ delta: Record<string, unknown> }> }>(response.body)
      .flatMap((frame) => frame.json.choices)
      .map((choice) => String(choice.delta["reasoning_content"] ?? ""))
      .join("");
    expect(reasoning).toBe("weighing the options");
  });

  it("emits only the unseen suffix when deltas already streamed part of it", async () => {
    const ctx = createTestContext({
      script: () => [
        { kind: "start", sessionId: "ses_1", messageId: "msg_1", model: MODEL, agent: "build", reasoningEnabled: true, reusedSession: false },
        { kind: "reasoning_delta", text: "think", ordinal: 0 },
        { kind: "reasoning_end", text: "thinking hard", ordinal: 0 },
        { kind: "text_delta", text: "Answer", ordinal: 0 },
        { kind: "end", finishReason: "stop", usage: { ...EMPTY_USAGE, inputTokens: 1, outputTokens: 1, totalTokens: 2 }, messageId: "msg_1" },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "hi" }], stream: true },
    });

    const reasoning = parseSseJson<{ choices: Array<{ delta: Record<string, unknown> }> }>(response.body)
      .flatMap((frame) => frame.json.choices)
      .map((choice) => String(choice.delta["reasoning_content"] ?? ""))
      .join("");
    expect(reasoning).toBe("thinking hard");
  });
});

describe("A3: the responses stream closes the orchestrator generator", () => {
  it("closes the generator when the turn fails before the head is committed", async () => {
    const base = createTestContext();
    let closes = 0;
    const ctx: AppContext = {
      ...base,
      completion: {
        ...base.completion,
        // The orchestrator's cleanup is a `finally`, so an unclosed generator
        // means the sticky-session record is never released.
        run: async function* (): AsyncGenerator<CompletionEvent> {
          try {
            yield { kind: "error", error: ApiError.unavailable("the upstream refused the turn") };
          } finally {
            closes += 1;
          }
        },
      },
    };
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: MODEL, input: "hi", stream: true },
    });

    expect(response.statusCode).toBeGreaterThanOrEqual(400);
    expect(closes).toBe(1);
  });

  it("closes the generator when the turn fails after the head is committed", async () => {
    const base = createTestContext();
    let closes = 0;
    const ctx: AppContext = {
      ...base,
      completion: {
        ...base.completion,
        run: async function* (): AsyncGenerator<CompletionEvent> {
          try {
            yield { kind: "start", sessionId: "ses_1", messageId: "msg_1", model: MODEL, agent: "build", reasoningEnabled: false, reusedSession: false };
            yield { kind: "text_delta", text: "partial", ordinal: 0 };
            yield { kind: "error", error: ApiError.unavailable("the stream broke") };
          } finally {
            closes += 1;
          }
        },
      },
    };
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: MODEL, input: "hi", stream: true },
    });

    expect(response.statusCode).toBe(200);
    expect(closes).toBe(1);
  });
});

describe("A5: /v1/responses rejects the fields it cannot honour", () => {
  it("rejects max_tool_calls instead of dropping it", async () => {
    const ctx = createTestContext({ script: () => [] });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: MODEL, input: "hi", max_tool_calls: 1 },
    });

    expect(response.statusCode).toBe(400);
    expect(response.json()).toMatchObject({ error: { code: "unsupported_parameter", param: "max_tool_calls" } });
  });

  it("rejects prompt_cache_key and safety_identifier", async () => {
    const ctx = createTestContext({ script: () => [] });
    const app = await buildServer(ctx);
    for (const field of ["prompt_cache_key", "safety_identifier"]) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/responses",
        headers: AUTH,
        payload: { model: MODEL, input: "hi", [field]: "value" },
      });
      expect(response.statusCode).toBe(400);
      expect(response.json()).toMatchObject({ error: { param: field } });
    }
  });
});

describe("A6: the Anthropic surface treats `null` as unset", () => {
  it("accepts null optional fields on /v1/messages", async () => {
    const ctx = createTestContext({
      script: () => [
        { kind: "start", sessionId: "ses_1", messageId: "msg_1", model: MODEL, agent: "build", reasoningEnabled: false, reusedSession: false },
        { kind: "text_end", text: "ok", ordinal: 0, messageId: "msg_1" },
        { kind: "end", finishReason: "stop", usage: { ...EMPTY_USAGE, inputTokens: 1, outputTokens: 1, totalTokens: 2 }, messageId: "msg_1" },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/messages",
      headers: { ...AUTH, "anthropic-version": "2023-06-01" },
      payload: {
        model: MODEL,
        max_tokens: 64,
        messages: [{ role: "user", content: "hi" }],
        system: null,
        tools: null,
        tool_choice: null,
        thinking: null,
        metadata: null,
        stop_sequences: null,
        temperature: null,
      },
    });

    expect(response.statusCode).toBe(200);
  });

  it("still rejects a null required field", async () => {
    const ctx = createTestContext({ script: () => [] });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/messages",
      headers: { ...AUTH, "anthropic-version": "2023-06-01" },
      payload: { model: MODEL, max_tokens: 64, messages: null },
    });

    expect(response.statusCode).toBe(400);
  });

  it("accepts null optional fields on /v1/messages/count_tokens", async () => {
    const ctx = createTestContext({ script: () => [] });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/messages/count_tokens",
      headers: { ...AUTH, "anthropic-version": "2023-06-01" },
      payload: { model: MODEL, messages: [{ role: "user", content: "hi" }], system: null, tools: null, thinking: null },
    });

    expect(response.statusCode).toBe(200);
  });
});

describe("M5: a large legal body is not turned into a 500 by `push(...)`", () => {
  it("resolves a message list with more sources than the engine argument limit", async () => {
    const { resolveMessageMedia } = await import("../src/adapter/openai/chat.js");
    const { createMediaBudget } = await import("../src/media/resolve.js");
    // One count slot: every source but the first is omitted before it is dialed,
    // so the case stays offline and fast while still building the full list.
    const config = testConfig({ maxAttachments: 1, maxAttachmentBytes: 1_000_000 });
    // One message carrying more parts than the engine's argument limit: the
    // per-message source array is what `push(...)` used to spread.
    const drafts = [
      {
        message: { role: "user" as const, text: "hi" },
        sources: Array.from({ length: 140_000 }, (_unused, index) =>
          index === 0 ? { dataUri: `data:image/png;base64,${PNG}` } : { url: "ftp://invalid.invalid/a.png" },
        ),
      },
    ];

    const messages = await resolveMessageMedia(drafts, config, {
      signal: new AbortController().signal,
      budget: createMediaBudget({ maxCount: config.maxAttachments, maxBytes: config.maxAttachmentBytes }),
      field: "messages",
    });

    expect(messages).toHaveLength(1);
  }, 30_000);
});
