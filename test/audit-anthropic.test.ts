/**
 * Regression tests for the Anthropic-owned findings of the eleventh audit pass.
 *
 * B-26 — buffered and streamed reasoning rendering share one gate.
 * I-01 — forbidden block/role combinations are rejected before media resolution.
 * I-14 — `stripNullFields()` must not let a JSON `__proto__` key reach a setter.
 * I-15 — the aggregate stop-sequence bound is named for the unit it enforces.
 */
import { createServer, type Server } from "node:http";
import type { FastifyInstance } from "fastify";
import { afterEach, describe, expect, it } from "vitest";

import { stripNullFields } from "../src/adapter/common/request.js";
import * as stopModule from "../src/adapter/common/stop.js";
import { ApiError } from "../src/errors.js";
import { buildServer } from "../src/server.js";
import { EMPTY_USAGE, type CompletionEvent, type Usage } from "../src/types/internal.js";
import { createTestContext, parseSse } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "deepseek-v4.1-flash-free";
const CANONICAL_MODEL = "opencode/deepseek-v4.1-flash-free";
/** 1x1 PNG, matching the fixture used by the other Anthropic tests. */
const PNG_1X1 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

interface AnthropicErrorBody {
  type: string;
  error: { type: string; message: string };
}

interface StreamFrame {
  type: string;
  content_block?: { type?: string };
  delta?: { type?: string; text?: string; thinking?: string };
}

const apps: FastifyInstance[] = [];
const servers: Server[] = [];

afterEach(async () => {
  await Promise.all(apps.splice(0).map((app) => app.close()));
  await Promise.all(
    servers.splice(0).map(
      (server) =>
        new Promise<void>((resolve) => {
          server.close(() => resolve());
        }),
    ),
  );
});

function usage(inputTokens: number, outputTokens: number, reasoningTokens = 0): Usage {
  return {
    ...EMPTY_USAGE,
    inputTokens,
    outputTokens,
    reasoningTokens,
    totalTokens: inputTokens + outputTokens + reasoningTokens,
  };
}

function startEvent(reasoningEnabled: boolean): CompletionEvent {
  return {
    kind: "start",
    sessionId: "ses_audit",
    messageId: "msg_audit",
    model: CANONICAL_MODEL,
    agent: "build",
    reusedSession: false,
    reasoningEnabled,
  };
}

async function server(events: CompletionEvent[]): Promise<FastifyInstance> {
  const app = await buildServer(createTestContext({ script: () => events }));
  apps.push(app);
  return app;
}

/** A loopback media fixture that counts every request it answers. */
async function mediaFixture(): Promise<{ base: string; hits: () => number }> {
  let hits = 0;
  const server = createServer((_request, response) => {
    hits += 1;
    response.writeHead(200, { "content-type": "image/png" });
    response.end(Buffer.from(PNG_1X1, "base64"));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  servers.push(server);
  const address = server.address();
  if (address === null || typeof address === "string") throw new Error("fixture server did not bind a TCP port");
  return { base: `http://127.0.0.1:${address.port}`, hits: () => hits };
}

function messageBody(payload: object) {
  return {
    method: "POST" as const,
    url: "/v1/messages",
    headers: { ...AUTH, "content-type": "application/json" },
    payload,
  };
}

describe("B-26: buffered and streamed reasoning share one gate", () => {
  const hiddenReasoning: CompletionEvent[] = [
    startEvent(false),
    { kind: "reasoning_delta", text: "a thought the caller must not see", ordinal: 0 },
    { kind: "reasoning_end", text: "a thought the caller must not see", ordinal: 0 },
    { kind: "text_delta", text: "Visible answer.", ordinal: 0 },
    { kind: "usage", usage: usage(5, 7) },
    { kind: "end", finishReason: "stop", usage: usage(5, 7), messageId: "msg_audit" },
  ];

  const shownReasoning: CompletionEvent[] = [
    startEvent(true),
    { kind: "reasoning_delta", text: "weighing the options", ordinal: 0 },
    { kind: "reasoning_end", text: "weighing the options", ordinal: 0 },
    { kind: "text_delta", text: "Visible answer.", ordinal: 0 },
    { kind: "usage", usage: usage(5, 7, 3) },
    { kind: "end", finishReason: "stop", usage: usage(5, 7, 3), messageId: "msg_audit" },
  ];

  function payload(stream: boolean) {
    return {
      model: MODEL,
      max_tokens: 64,
      stream,
      thinking: { type: "enabled", budget_tokens: 2_048 },
      messages: [{ role: "user", content: "Think about it" }],
    };
  }

  it("renders no thinking block on either path when reasoningEnabled is false", async () => {
    const app = await server(hiddenReasoning);

    const buffered = await app.inject(messageBody(payload(false)));
    expect(buffered.statusCode).toBe(200);
    const body = JSON.parse(buffered.body) as {
      content: Array<{ type: string; text?: string }>;
      x_opencode: { reasoning?: { enabled?: boolean } };
    };
    expect(body.content).toEqual([{ type: "text", text: "Visible answer." }]);
    expect(body.x_opencode.reasoning?.enabled).toBe(false);

    const streamed = await app.inject(messageBody(payload(true)));
    expect(streamed.statusCode).toBe(200);
    const frames = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    expect(frames.some((frame) => frame.content_block?.type === "thinking")).toBe(false);
    expect(frames.some((frame) => frame.delta?.type === "thinking_delta")).toBe(false);
    const visible = frames
      .filter((frame) => frame.delta?.type === "text_delta")
      .map((frame) => frame.delta?.text ?? "")
      .join("");
    expect(visible).toBe("Visible answer.");
  });

  it("still renders the thinking block on both paths when reasoningEnabled is true", async () => {
    const app = await server(shownReasoning);

    const buffered = await app.inject(messageBody(payload(false)));
    expect(buffered.statusCode).toBe(200);
    const body = JSON.parse(buffered.body) as { content: Array<{ type: string; thinking?: string }> };
    expect(body.content.map((block) => block.type)).toEqual(["thinking", "text"]);
    expect(body.content[0]?.thinking).toBe("weighing the options");

    const streamed = await app.inject(messageBody(payload(true)));
    const frames = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    expect(frames.filter((frame) => frame.content_block?.type === "thinking")).toHaveLength(1);
    const thinking = frames
      .filter((frame) => frame.delta?.type === "thinking_delta")
      .map((frame) => frame.delta?.thinking ?? "")
      .join("");
    expect(thinking).toBe("weighing the options");
  });
});

describe("I-01: block-role validation precedes media resolution", () => {
  async function appWithFixture(): Promise<{ app: FastifyInstance; base: string; hits: () => number }> {
    const fixture = await mediaFixture();
    const app = await buildServer(
      createTestContext({ config: { allowRemoteMediaUrls: true, allowPrivateMediaUrls: true } }),
    );
    apps.push(app);
    return { app, ...fixture };
  }

  function errorBody(responseBody: string): AnthropicErrorBody {
    return JSON.parse(responseBody) as AnthropicErrorBody;
  }

  it("rejects a tool_result nested on an assistant message without fetching its media", async () => {
    const { app, base, hits } = await appWithFixture();

    const response = await app.inject(
      messageBody({
        model: MODEL,
        max_tokens: 64,
        messages: [
          { role: "user", content: "Use the tool" },
          {
            role: "assistant",
            content: [
              {
                type: "tool_result",
                tool_use_id: "toolu_1",
                content: [{ type: "image", source: { type: "url", url: `${base}/nested.png` } }],
              },
            ],
          },
        ],
      }),
    );

    expect(response.statusCode).toBe(400);
    const body = errorBody(response.body);
    expect(body.error.type).toBe("invalid_request_error");
    expect(body.error.message).toContain("`tool_result` blocks are only allowed in user messages.");
    expect(hits()).toBe(0);
  });

  it("rejects a tool_use on a user message before fetching sibling media", async () => {
    const { app, base, hits } = await appWithFixture();

    const response = await app.inject(
      messageBody({
        model: MODEL,
        max_tokens: 64,
        messages: [
          {
            role: "user",
            content: [
              { type: "image", source: { type: "url", url: `${base}/sibling.png` } },
              { type: "tool_use", id: "toolu_2", name: "lookup", input: {} },
            ],
          },
        ],
      }),
    );

    expect(response.statusCode).toBe(400);
    const body = errorBody(response.body);
    expect(body.error.type).toBe("invalid_request_error");
    expect(body.error.message).toContain("`tool_use` blocks are only allowed in assistant messages.");
    expect(hits()).toBe(0);
  });

  it("validates every message before resolving media of an earlier valid one", async () => {
    const { app, base, hits } = await appWithFixture();

    const response = await app.inject(
      messageBody({
        model: MODEL,
        max_tokens: 64,
        messages: [
          {
            role: "user",
            content: [{ type: "image", source: { type: "url", url: `${base}/first.png` } }],
          },
          { role: "assistant", content: "Using the tool." },
          {
            role: "user",
            content: [{ type: "tool_use", id: "toolu_3", name: "lookup", input: {} }],
          },
        ],
      }),
    );

    expect(response.statusCode).toBe(400);
    expect(errorBody(response.body).error.message).toContain(
      "`tool_use` blocks are only allowed in assistant messages.",
    );
    expect(hits()).toBe(0);
  });
});

describe("I-14: stripNullFields resists __proto__ keys", () => {
  const UNSET: ReadonlySet<string> = new Set(["temperature", "system"]);

  it("returns the original object when there is nothing to strip", () => {
    const body = { model: "m", temperature: 0.5 };
    expect(stripNullFields(body, UNSET)).toBe(body);
  });

  it("keeps an own __proto__ key as data without changing the prototype", () => {
    const body = JSON.parse('{"__proto__":{"polluted":true},"temperature":null,"model":"m"}') as Record<
      string,
      unknown
    >;

    const normalised = stripNullFields(body, UNSET) as Record<string, unknown>;

    expect(normalised).not.toBe(body);
    expect(Object.getPrototypeOf(normalised)).toBe(Object.prototype);
    expect(Object.hasOwn(normalised, "__proto__")).toBe(true);
    expect(normalised["__proto__"]).toEqual({ polluted: true });
    expect(Object.hasOwn(normalised, "temperature")).toBe(false);
    expect(normalised["model"]).toBe("m");
    expect((normalised as { polluted?: unknown }).polluted).toBeUndefined();
    expect(({} as { polluted?: unknown }).polluted).toBeUndefined();
  });
});

describe("I-15: the stop-sequence bound is named for the unit it enforces", () => {
  it("exports MAX_STOP_SEQUENCE_CHARS and no byte-named alias", () => {
    expect(stopModule.MAX_STOP_SEQUENCE_CHARS).toBe(1024);
    expect((stopModule as unknown as Record<string, unknown>)["MAX_STOP_SEQUENCE_BYTES"]).toBeUndefined();
  });

  it("counts characters rather than UTF-8 bytes across the combined cap", () => {
    // 250 two-byte characters: 250 characters but 500 UTF-8 bytes per entry.
    const entry = "é".repeat(250);
    const underCap = Array.from({ length: 4 }, () => entry);
    expect(stopModule.normaliseStopSequences(underCap, "stop")).toHaveLength(4);

    try {
      stopModule.normaliseStopSequences(Array.from({ length: 5 }, () => entry), "stop");
      expect.unreachable("a combined character count over the cap must be rejected");
    } catch (error) {
      expect(error).toBeInstanceOf(ApiError);
      const apiError = error as ApiError;
      expect(apiError.status).toBe(400);
      expect(apiError.param).toBe("stop");
      expect(apiError.message).toContain("at most 1024 characters");
    }
  });
});
