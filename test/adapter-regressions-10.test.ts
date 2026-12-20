import { describe, expect, it } from "vitest";
import { reasoningFromEffort, resolveVariant } from "../src/adapter/common/reasoning.js";
import { StopSequenceFilter, truncateAtStopSequences } from "../src/adapter/common/stop.js";
import { estimateTokens } from "../src/adapter/common/usage.js";
import { ApiError } from "../src/errors.js";
import { buildServer } from "../src/server.js";
import { createTestContext, parseSse, parseSseJson } from "./helpers/context.js";

const MODEL = "opencode/seaglass-alpha-free";

async function post(
  app: Awaited<ReturnType<typeof buildServer>>,
  url: string,
  payload: unknown,
): Promise<ReturnType<typeof app.inject>> {
  return app.inject({
    method: "POST",
    url,
    headers: { authorization: "Bearer test-key" },
    payload: payload as Record<string, unknown>,
  });
}

describe("round 10 adapter and common regressions", () => {
  it("B-01 keeps streamed stop-filter output identical to buffered truncation for overlapping delimiters", () => {
    const sequences = ["abc", "b"];
    const filter = new StopSequenceFilter(sequences);
    const streamed = `${filter.push("ab")}${filter.push("c")}${filter.finish()}`;
    expect(streamed).toBe(truncateAtStopSequences("abc", sequences));
    expect(streamed).toBe("");
    expect(filter.matchedSequence).toBe("abc");

    const later = new StopSequenceFilter(sequences);
    const laterStreamed = `${later.push("xab")}${later.push("c")}${later.finish()}`;
    expect(laterStreamed).toBe(truncateAtStopSequences("xabc", sequences));
    expect(laterStreamed).toBe("x");
    expect(later.matchedSequence).toBe("abc");
  });

  it("B-06 reports the effective reasoning state on streamed Anthropic responses", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const payload = {
        model: "opencode/big-pickle",
        max_tokens: 16,
        messages: [{ role: "user", content: "think" }],
        thinking: { type: "enabled", budget_tokens: 2_048 },
      };
      const buffered = await post(app, "/v1/messages", payload);
      const streamed = await post(app, "/v1/messages", { ...payload, stream: true });
      const closing = parseSse(streamed.body).find((frame) => frame.event === "message_delta");
      const bufferedReasoning = JSON.parse(buffered.body).x_opencode.reasoning;
      const streamedReasoning = JSON.parse(closing?.data ?? "{}").x_opencode?.reasoning;
      expect(streamedReasoning).toEqual(bufferedReasoning);
      expect(streamedReasoning).toMatchObject({ requested: true, enabled: false });
    } finally {
      await app.close();
    }
  });

  it("B-07 does not report reasoning enabled for #default or unavailable explicit variants", () => {
    const requested = { enabled: true, effort: "high" as const };
    expect(
      resolveVariant({ available: ["default"], explicitVariant: "default", reasoning: requested, mode: "on-request" }),
    ).toMatchObject({ reasoningEnabled: false });
    expect(
      resolveVariant({ available: ["default"], explicitVariant: "high", reasoning: requested, mode: "on-request" }),
    ).toMatchObject({ reasoningEnabled: false });
    expect(
      resolveVariant({ available: ["default"], explicitVariant: "none", reasoning: requested, mode: "on-request" }),
    ).toMatchObject({ reasoningEnabled: false });
    expect(
      resolveVariant({
        available: ["default", "low", "high"],
        explicitVariant: "high",
        reasoning: requested,
        mode: "on-request",
      }),
    ).toMatchObject({ variant: "high", reasoningEnabled: true });
  });

  it("B-08 preserves string input on /v1/responses instead of trimming it", async () => {
    let seen: Array<{ role: string; text: string }> = [];
    const ctx = createTestContext({ onRun: (request) => { seen = request.messages; } });
    const app = await buildServer(ctx);
    try {
      const input = "\n  keep indentation  \n";
      const response = await post(app, "/v1/responses", { model: MODEL, input });
      expect(response.statusCode).toBe(200);
      expect(seen).toEqual([{ role: "user", text: input }]);
      const whitespace = await post(app, "/v1/responses", { model: MODEL, input: "   \n\t" });
      expect(whitespace.statusCode).toBe(400);
    } finally {
      await app.close();
    }
  });

  it("B-09 rejects Responses requests whose input contributes nothing despite instructions", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const whitespace = await post(app, "/v1/responses", {
        model: MODEL,
        instructions: "   \n\t",
        input: [{ role: "user", content: "" }],
      });
      expect(whitespace.statusCode).toBe(400);
      const onlyReference = await post(app, "/v1/responses", {
        model: MODEL,
        instructions: "Be brief.",
        input: [{ type: "item_reference", id: "resp_missing" }],
      });
      expect(onlyReference.statusCode).toBe(400);
    } finally {
      await app.close();
    }
  });

  it("B-09 rejects whitespace-only Anthropic blocks and system-only conversations", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const whitespaceBlocks = await post(app, "/v1/messages", {
        model: MODEL,
        max_tokens: 16,
        messages: [{ role: "user", content: [{ type: "text", text: "   " }] }],
      });
      expect(whitespaceBlocks.statusCode).toBe(400);
      const whitespaceCount = await post(app, "/v1/messages/count_tokens", {
        model: MODEL,
        messages: [{ role: "user", content: [{ type: "text", text: "   " }] }],
      });
      expect(whitespaceCount.statusCode).toBe(400);
      const systemOnly = await post(app, "/v1/messages", {
        model: MODEL,
        max_tokens: 16,
        system: "You are helpful.",
        messages: [{ role: "user", content: "" }],
      });
      expect(systemOnly.statusCode).toBe(400);
    } finally {
      await app.close();
    }
  });

  it("B-10 rejects inherited prototype keys in effort lookups", () => {
    expect(() => reasoningFromEffort("constructor")).toThrowError(ApiError);
    try {
      reasoningFromEffort("constructor");
      expect.unreachable("constructor is not a thinking effort");
    } catch (error) {
      expect(error).toBeInstanceOf(ApiError);
      expect((error as ApiError).status).toBe(400);
      expect((error as ApiError).param).toBe("reasoning_effort");
    }
  });

  it("B-10 treats prototype names as ordinary audio formats instead of crashing", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const chat = await post(app, "/v1/chat/completions", {
        model: "opencode/mimo-v2.6-flash-free",
        messages: [
          { role: "user", content: [{ type: "input_audio", input_audio: { data: "AAAA", format: "constructor" } }] },
        ],
      });
      expect(chat.statusCode).toBe(200);
      const responses = await post(app, "/v1/responses", {
        model: "opencode/mimo-v2.6-flash-free",
        input: [
          { role: "user", content: [{ type: "input_audio", input_audio: { data: "AAAA", format: "constructor" } }] },
        ],
      });
      expect(responses.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });

  it("B-10 does not resolve inherited model-alias properties", async () => {
    const ctx = createTestContext({ config: { modelAliases: { fast: "opencode/big-pickle" } } });
    const app = await buildServer(ctx);
    try {
      for (const id of ["toString", "constructor", "hasOwnProperty"]) {
        const response = await app.inject({
          method: "GET",
          url: `/v1/models/${id}`,
          headers: { authorization: "Bearer test-key" },
        });
        expect(response.statusCode).toBe(404);
        expect(JSON.parse(response.body).error.code).toBe("model_not_found");
      }
      const alias = await app.inject({
        method: "GET",
        url: "/v1/models/fast",
        headers: { authorization: "Bearer test-key" },
      });
      expect(alias.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });

  it("B-14 marks cancelled streamed OpenAI chat and legacy completions as interrupted", async () => {
    const ctx = createTestContext({
      script: (request) => [
        {
          kind: "start",
          sessionId: "ses_test",
          messageId: "msg_test",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        },
        { kind: "text_delta", text: "partial", ordinal: 0 },
        {
          kind: "end",
          finishReason: "cancelled",
          usage: {
            inputTokens: 1,
            outputTokens: 1,
            reasoningTokens: 0,
            cacheReadTokens: 0,
            cacheWriteTokens: 0,
            totalTokens: 2,
          },
          messageId: "msg_test",
        },
      ],
    });
    const app = await buildServer(ctx);
    try {
      const chat = await post(app, "/v1/chat/completions", {
        model: MODEL,
        stream: true,
        messages: [{ role: "user", content: "hi" }],
      });
      const chatChunks = parseSseJson<{ choices: Array<{ finish_reason: string | null }>; x_opencode?: { interrupted?: boolean } }>(chat.body)
        .map((frame) => frame.json)
        .filter((chunk) => chunk.choices[0]?.finish_reason !== null);
      expect(chatChunks.at(-1)?.x_opencode?.interrupted).toBe(true);

      const completions = await post(app, "/v1/completions", {
        model: MODEL,
        prompt: "hi",
        stream: true,
      });
      const completionChunks = parseSseJson<{ choices: Array<{ finish_reason: string | null }>; x_opencode?: { interrupted?: boolean } }>(completions.body)
        .map((frame) => frame.json)
        .filter((chunk) => chunk.choices[0]?.finish_reason !== null);
      expect(completionChunks.at(-1)?.x_opencode?.interrupted).toBe(true);
    } finally {
      await app.close();
    }
  });

  it("B-15 counts refusal parts and accepts null optionals on secondary OpenAI routes", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const refusal = "x".repeat(400);
      const refused = await post(app, "/v1/responses/input_tokens", {
        model: MODEL,
        input: [{ role: "user", content: [{ type: "refusal", refusal }] }],
      });
      const plain = await post(app, "/v1/responses/input_tokens", {
        model: MODEL,
        input: [{ role: "user", content: [{ type: "input_text", text: refusal }] }],
      });
      expect(JSON.parse(refused.body).input_tokens).toBe(JSON.parse(plain.body).input_tokens);
      expect(JSON.parse(refused.body).input_tokens).toBeGreaterThan(1);

      const instructionsNull = await post(app, "/v1/responses/input_tokens", {
        model: MODEL,
        input: "hi",
        instructions: null,
      });
      expect(instructionsNull.statusCode).toBe(200);
      const toolsNull = await post(app, "/v1/responses/input_tokens", {
        model: MODEL,
        input: "hi",
        tools: null,
      });
      expect(toolsNull.statusCode).toBe(200);
      const echoNull = await post(app, "/v1/completions", { model: MODEL, prompt: "hi", echo: null });
      expect(echoNull.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });

  it("B-16 counts astral-plane CJK ideographs as one token each", () => {
    expect(estimateTokens("中".repeat(400))).toBe(400);
    expect(estimateTokens("𠀀".repeat(400))).toBe(400);
    expect(estimateTokens("😀".repeat(400))).toBe(100);
  });

  it("I-01 keeps Responses buffered and streamed output order aligned for text-then-reasoning", async () => {
    const ctx = createTestContext({
      script: (request) => [
        {
          kind: "start",
          sessionId: "ses_test",
          messageId: "msg_test",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: true,
        },
        { kind: "text_delta", text: "Hello", ordinal: 0 },
        { kind: "reasoning_delta", text: "think", ordinal: 0 },
        { kind: "reasoning_end", text: "think", ordinal: 0 },
        { kind: "text_end", text: "Hello", ordinal: 0 },
        {
          kind: "end",
          finishReason: "stop",
          usage: {
            inputTokens: 1,
            outputTokens: 1,
            reasoningTokens: 1,
            cacheReadTokens: 0,
            cacheWriteTokens: 0,
            totalTokens: 3,
          },
          messageId: "msg_test",
        },
      ],
    });
    const app = await buildServer(ctx);
    try {
      const payload = { model: MODEL, input: "hi", reasoning: { effort: "high" } };
      const buffered = await post(app, "/v1/responses", payload);
      const streamed = await post(app, "/v1/responses", { ...payload, stream: true });
      const bufferedOrder = JSON.parse(buffered.body).output.map((item: { type: string }) => item.type);
      const frames = parseSseJson<{
        type: string;
        item?: { type: string };
        response?: { output: Array<{ type: string }> };
      }>(streamed.body).map((frame) => frame.json);
      const streamedOrder = frames
        .filter((frame) => frame.type === "response.output_item.done")
        .map((frame) => frame.item?.type);
      expect(bufferedOrder).toEqual(["message", "reasoning"]);
      expect(streamedOrder).toEqual(bufferedOrder);
    } finally {
      await app.close();
    }
  });
});
