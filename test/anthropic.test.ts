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
import {
  parseAnthropicMessagesBody,
  toInternalRequest,
  truncateAtStopSequence,
} from "../src/adapter/anthropic/messages.js";
import { MAX_STOP_SEQUENCE_LENGTH } from "../src/adapter/common/stop.js";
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
  content_block?: {
    type?: string;
    id?: string;
    name?: string;
    thinking?: string;
    text?: string;
    signature?: string;
  };
  delta?: {
    type?: string;
    stop_reason?: string | null;
    stop_sequence?: string | null;
    partial_json?: string;
    signature?: string;
    thinking?: string;
    text?: string;
  };
  usage?: Record<string, number>;
  message?: {
    id?: string;
    model?: string;
    role?: string;
    usage?: Record<string, number>;
    x_opencode?: { unapplied?: string[] };
  };
  x_opencode?: { interrupted?: boolean; unapplied?: string[]; cost?: number };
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
      interrupted: false,
      // Reported on both paths so a caller can tell a request whose thinking
      // block could not be honoured from one that was.
      reasoning: { requested: false, enabled: false },
      // `max_tokens` is required by the Anthropic API and cannot be applied by
      // the OpenCode agent loop, so it is always named as unapplied.
      unapplied: ["max_tokens"],
    });
    // The Anthropic spec has no `object` field.
    expect((body as unknown as Record<string, unknown>)["object"]).toBeUndefined();
  });

  it("reports an unsatisfiable thinking request on both paths", async () => {
    // `big-pickle` exposes no thinking-effort variants, so `resolveVariant()`
    // disables reasoning. The OpenAI surfaces already publish that outcome;
    // without it here a request whose thinking block could not be honoured looked
    // identical to one that was.
    const { app } = await serverWith();
    const payload = {
      model: "opencode/big-pickle",
      max_tokens: 16,
      messages: [{ role: "user", content: "think" }],
      thinking: { type: "enabled", budget_tokens: 2_048 },
    };

    const buffered = await post(app, "/v1/messages", payload);
    expect(buffered.statusCode).toBe(200);
    const body = JSON.parse(buffered.body) as AnthropicResponseBody;
    expect(body.x_opencode["reasoning"]).toMatchObject({ requested: true, enabled: false });

    // The streamed key mirrors the `start` event's own `reasoningEnabled` (the
    // fixture reports it as true), which is the only source a stream has; the
    // point of the key is that the caller can see the flag at all.
    const streamed = await post(app, "/v1/messages", { ...payload, stream: true });
    expect(streamed.statusCode).toBe(200);
    const closing = parseSse(streamed.body).find((frame) => frame.event === "message_delta");
    const delta = JSON.parse(closing?.data ?? "{}") as { x_opencode?: { reasoning?: unknown } };
    expect(delta.x_opencode?.reasoning).toMatchObject({ requested: true });
    expect(delta.x_opencode?.reasoning).toHaveProperty("enabled");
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

  it("rejects a media block on an assistant message before resolving it", async () => {
    // The assistant turn never forwards attachments, so the block used to be
    // downloaded, charged to the media budget and then silently dropped.
    let ran = false;
    const { app } = await serverWith({
      onRun: () => {
        ran = true;
      },
    });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 8,
      messages: [
        { role: "user", content: "hi" },
        {
          role: "assistant",
          content: [{ type: "image", source: { type: "base64", media_type: "image/png", data: PNG_1X1 } }],
        },
      ],
    });

    expect(response.statusCode).toBe(400);
    const body = JSON.parse(response.body) as AnthropicErrorBody;
    expect(body.error.type).toBe("invalid_request_error");
    expect(body.error.message).toContain("only supported on `user` messages");
    expect(ran).toBe(false);

    await expect(
      toInternalRequest(
        parseAnthropicMessagesBody({
          model: MODEL,
          max_tokens: 8,
          messages: [
            { role: "user", content: "hi" },
            {
              role: "assistant",
              content: [{ type: "image", source: { type: "base64", media_type: "image/png", data: PNG_1X1 } }],
            },
          ],
        }),
        { ctx: createTestContext(), model: MODEL },
      ),
    ).rejects.toMatchObject({ code: "invalid_request", param: "messages" });
  });

  it("rejects an unknown thinking effort instead of bucketing it to medium", async () => {
    let ran = false;
    const { app } = await serverWith({
      onRun: () => {
        ran = true;
      },
    });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 8,
      messages: [{ role: "user", content: "think hard" }],
      thinking: { type: "enabled", effort: "banana" },
    });

    expect(response.statusCode).toBe(400);
    const body = JSON.parse(response.body) as AnthropicErrorBody;
    expect(body.error.type).toBe("invalid_request_error");
    expect(body.error.message).toContain("thinking.effort");
    expect(ran).toBe(false);
  });

  it("resolves media inside tool_result content onto the user turn", async () => {
    const capture: { request?: InternalRequest } = {};
    const { app } = await serverWith({
      onRun: (request) => {
        capture.request = request;
      },
    });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      messages: [
        { role: "user", content: "What is the weather?" },
        { role: "assistant", content: [{ type: "tool_use", id: "toolu_shot", name: "screenshot", input: {} }] },
        {
          role: "user",
          content: [
            {
              type: "tool_result",
              tool_use_id: "toolu_shot",
              content: [
                { type: "text", text: "15 degrees" },
                { type: "image", source: { type: "base64", media_type: "image/png", data: PNG_1X1 } },
              ],
            },
          ],
        },
      ],
    });

    expect(response.statusCode).toBe(200);
    const messages = capture.request?.messages ?? [];
    const tool = messages.at(-1);
    expect(tool?.role).toBe("tool");
    expect(tool?.text).toContain("15 degrees");
    expect(tool?.text).not.toContain("[image content omitted]");

    // The attachment must ride on the user turn: that is the only turn
    // `collectAttachments` forwards upstream.
    const user = messages.filter((message) => message.role === "user").at(-1);
    expect(user?.attachments?.[0]?.mime).toBe("image/png");
    expect(user?.attachments?.[0]?.kind).toBe("image");
  });

  it("merges an inline-text document in tool_result content into the tool text", async () => {
    const capture: { request?: InternalRequest } = {};
    const { app } = await serverWith({
      onRun: (request) => {
        capture.request = request;
      },
    });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      messages: [
        { role: "user", content: "Read the report" },
        { role: "assistant", content: [{ type: "tool_use", id: "toolu_doc", name: "read", input: {} }] },
        {
          role: "user",
          content: [
            {
              type: "tool_result",
              tool_use_id: "toolu_doc",
              content: [
                { type: "text", text: "see" },
                { type: "document", source: { type: "text", media_type: "text/plain", data: "15 degrees" } },
              ],
            },
          ],
        },
      ],
    });

    expect(response.statusCode).toBe(200);
    const messages = capture.request?.messages ?? [];
    const tool = messages.at(-1);
    expect(tool?.role).toBe("tool");
    expect(tool?.text).toContain("see");
    expect(tool?.text).toContain("15 degrees");
    expect(tool?.text).not.toContain("[document content omitted]");
    // An inline-text document carries no bytes, so nothing is forwarded.
    expect(messages.every((message) => (message.attachments ?? []).length === 0)).toBe(true);
  });

  it("marks a failed tool_result in the tool text", async () => {
    const capture: { request?: InternalRequest } = {};
    const { app } = await serverWith({
      onRun: (request) => {
        capture.request = request;
      },
    });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      messages: [
        { role: "user", content: "Check the status" },
        { role: "assistant", content: [{ type: "tool_use", id: "toolu_err", name: "status", input: {} }] },
        {
          role: "user",
          content: [
            { type: "tool_result", tool_use_id: "toolu_err", is_error: true, content: "boom" },
          ],
        },
      ],
    });

    expect(response.statusCode).toBe(200);
    const tool = (capture.request?.messages ?? []).at(-1);
    expect(tool?.role).toBe("tool");
    expect(tool?.text).toBe("[tool error]\nboom");
  });

  it("resolves the media blocks of one message concurrently, keeping declaration order", async () => {
    // The fixture stays open for 60 ms per request and records how many it was
    // answering at once: overlap is asserted on that counter, never on elapsed
    // wall-clock time, because a shared CI runner adds tens of milliseconds to a
    // whole request and a margin below that flakes (it did, on Windows).
    let inFlight = 0;
    let maxConcurrent = 0;
    const requests: string[] = [];
    const fixture = createServer((request, response) => {
      inFlight += 1;
      maxConcurrent = Math.max(maxConcurrent, inFlight);
      requests.push(request.url ?? "");
      response.once("close", () => {
        inFlight -= 1;
      });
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
      // The fixture only exists on loopback, which the default configuration
      // now refuses (A1); this test is about concurrent media resolution.
      config: { allowPrivateMediaUrls: true },
      onRun: (request) => {
        capture.request = request;
      },
    });
    try {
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

      expect(response.statusCode).toBe(200);
      const origins = capture.request?.messages[0]?.attachments?.map((attachment) => attachment.origin);
      // `Attachment.origin` stores `host + pathname` only, so a remote URL can
      // never leak its scheme, userinfo or query string (P16).
      expect(origins).toEqual([`127.0.0.1:${address.port}/first.png`, `127.0.0.1:${address.port}/second.png`]);
      // Both downloads were open at once, in declaration order. A serial resolver
      // would never exceed one in-flight request.
      expect(maxConcurrent).toBe(2);
      expect(requests).toEqual(["/first.png", "/second.png"]);
    } finally {
      fixture.closeAllConnections();
      await new Promise<void>((resolve) => fixture.close(() => resolve()));
    }
  });

  it("accepts a data: URI in an image source.url (P-14)", async () => {
    // README.md documents `source.url` as "a `data:` URI or an `http(s)://`
    // URL". Every url source used to be handed to the remote resolver, whose
    // scheme allow-list rejects `data:` with 400 invalid_attachment.
    const capture: { request?: InternalRequest } = {};
    const { app } = await serverWith({
      onRun: (request) => {
        capture.request = request;
      },
    });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      messages: [
        {
          role: "user",
          content: [{ type: "image", source: { type: "url", url: `data:image/png;base64,${PNG_1X1}` } }],
        },
      ],
    });

    expect(response.statusCode).toBe(200);
    const attachments = capture.request?.messages[0]?.attachments ?? [];
    expect(attachments.map((attachment) => attachment.mime)).toEqual(["image/png"]);
    expect(attachments[0]?.data).toBe(PNG_1X1);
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

  it("maps output_config onto the internal reasoning and response format", async () => {
    // P10: `output_config` is the current Anthropic spelling for a
    // thinking-effort request plus a structured-output format. It used to be
    // silently ignored (no schema entry), so a caller got neither.
    const captures: InternalRequest[] = [];
    const { app } = await serverWith({ onRun: (request) => captures.push(request) });
    const send = async (output_config: unknown): Promise<number> => {
      const response = await post(app, "/v1/messages", {
        model: MODEL,
        max_tokens: 64,
        messages: [{ role: "user", content: "Answer" }],
        output_config,
      });
      return response.statusCode;
    };

    expect(
      await send({ effort: "high", format: { type: "json_schema", schema: { type: "object", properties: {} } } }),
    ).toBe(200);
    expect(captures[0]?.reasoning).toEqual({ enabled: true, effort: "high" });
    expect(captures[0]?.responseFormat).toEqual({
      type: "json_schema",
      schema: { type: "object", properties: {} },
    });

    // `json_object` bridges to the same internal shape the OpenAI surfaces use.
    expect(await send({ format: { type: "json_object" } })).toBe(200);
    expect(captures[1]?.reasoning).toBeUndefined();
    expect(captures[1]?.responseFormat).toEqual({ type: "json_object" });

    // `type: "text"` requests no format; an empty object requests neither.
    expect(await send({ format: { type: "text" } })).toBe(200);
    expect(captures[2]?.responseFormat).toBeUndefined();
    expect(await send({})).toBe(200);
    expect(captures[3]?.reasoning).toBeUndefined();
    expect(captures[3]?.responseFormat).toBeUndefined();

    // Effort aliases keep working (the same table `reasoning_effort` uses).
    expect(await send({ effort: "extra-high" })).toBe(200);
    expect(captures[4]?.reasoning).toEqual({ enabled: true, effort: "xhigh" });
  });

  it("lets the documented thinking object win over output_config", async () => {
    // P10: `output_config.effort` is only consulted when `thinking` is absent,
    // so an existing caller that sends both keeps its previous behaviour.
    const captures: InternalRequest[] = [];
    const { app } = await serverWith({ onRun: (request) => captures.push(request) });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      messages: [{ role: "user", content: "Answer" }],
      thinking: { type: "enabled", budget_tokens: 30_000 },
      output_config: { effort: "low", format: { type: "json_object" } },
    });

    expect(response.statusCode).toBe(200);
    expect(captures[0]?.reasoning).toEqual({ enabled: true, budgetTokens: 30_000 });
    // The non-reasoning half of `output_config` is still applied.
    expect(captures[0]?.responseFormat).toEqual({ type: "json_object" });
  });

  it("treats output_config: null as unset", async () => {
    const captures: InternalRequest[] = [];
    const { app } = await serverWith({ onRun: (request) => captures.push(request) });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      messages: [{ role: "user", content: "Answer" }],
      output_config: null,
    });

    expect(response.statusCode).toBe(200);
    expect(captures[0]?.reasoning).toBeUndefined();
    expect(captures[0]?.responseFormat).toBeUndefined();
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
    // The signature subject is the gateway message id of the response: the
    // streamed path has to sign before the upstream id is known, so both paths
    // key on the one id they both already have (P11). Pinned to the response id
    // so a signature that stopped being derived from it cannot pass.
    expect(Buffer.from(String(signature), "base64").toString("utf8")).toBe(
      `opencode-api:${body.id}`,
    );
    expect(body.content[1]).toEqual({ type: "text", text: "Answer." });
  });

  it("streams a signature_delta before the thinking block stop", async () => {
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

    // The signature is derived from the gateway message id of its own response
    // (P11). It cannot equal the buffered response's signature: that is a
    // different HTTP request with its own `msg_…` id, which is exactly why the
    // subject is the gateway id rather than the upstream one.
    const bufferedBody = JSON.parse(buffered.body) as AnthropicResponseBody;
    const bufferedSignature = bufferedBody.content[0]?.["signature"];
    expect(typeof bufferedSignature).toBe("string");
    expect(Buffer.from(String(bufferedSignature), "base64").toString("utf8")).toBe(
      `opencode-api:${bufferedBody.id}`,
    );
    const streamedId = payloads.find((frame) => frame.type === "message_start")?.message?.id;
    expect(Buffer.from(String(payloads[signatureAt]?.delta?.signature), "base64").toString("utf8")).toBe(
      `opencode-api:${streamedId}`,
    );

    // Anthropic's streaming reference opens the thinking block with an empty
    // `signature` field and delivers the real value in the signature_delta; the
    // Python SDK types `ThinkingBlock.signature` as a required `str`.
    const thinkingStart = payloads.find(
      (frame) => frame.type === "content_block_start" && frame.content_block?.type === "thinking",
    );
    expect(thinkingStart?.content_block).toEqual({ type: "thinking", thinking: "", signature: "" });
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

  it("keys the thinking signature on the gateway message id when the upstream id arrives late", async () => {
    // P11 regression. `start` carries no upstream assistant id and the id only
    // arrives on the step-scoped `reasoning_end`: the streamed path closes the
    // thinking block (signature_delta + content_block_stop) at that point in
    // real turns before the id is known, so it used to sign with the gateway id
    // while the buffered path signed with the upstream id — the two paths
    // disagreed for the same turn. Both now use the gateway message id.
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
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      thinking: { type: "enabled", budget_tokens: 2_048 },
      messages: [{ role: "user", content: "Think only" }],
    });

    const streamed = await post(app, "/v1/messages", payload(true));
    const buffered = await post(app, "/v1/messages", payload(false));
    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const signature = payloads.find((frame) => frame.delta?.type === "signature_delta")?.delta?.signature;
    const streamedId = payloads.find((frame) => frame.type === "message_start")?.message?.id;

    const bufferedBody = JSON.parse(buffered.body) as AnthropicResponseBody;
    const bufferedSignature = bufferedBody.content[0]?.["signature"];
    expect(typeof streamedId).toBe("string");
    expect(typeof bufferedSignature).toBe("string");
    // Both signatures are derived from the id of their own response…
    expect(Buffer.from(String(signature), "base64").toString("utf8")).toBe(`opencode-api:${streamedId}`);
    expect(Buffer.from(String(bufferedSignature), "base64").toString("utf8")).toBe(
      `opencode-api:${bufferedBody.id}`,
    );
    // …and neither uses the upstream id, which the streamed path cannot know
    // when it has to close the thinking block.
    expect(Buffer.from(String(signature), "base64").toString("utf8")).not.toContain("msg_late");
  });

  it("signs with the gateway id when the assistant id only arrives on step events", async () => {
    // The real orchestrator yields `start` before the upstream id is known and
    // reports it on the step-scoped end events; the thinking block closes before
    // that on the streamed path, so both adapters key the signature on the
    // gateway message id they both already hold (P11).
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
    expect(Buffer.from(String(bufferedSignature), "base64").toString("utf8")).toBe(
      `opencode-api:${bufferedBody.id}`,
    );
    // Each path signs with the gateway id of its own response (P11), so the two
    // signatures are equal in form and never keyed on the upstream id that only
    // one of the two paths can know at signing time.
    const streamedId = payloads.find((frame) => frame.type === "message_start")?.message?.id;
    expect(Buffer.from(String(payloads[signatureAt]?.delta?.signature), "base64").toString("utf8")).toBe(
      `opencode-api:${streamedId}`,
    );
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

    // A tool-only turn has no text block, so the streamed content must match the
    // buffered array: one tool_use block at index 0 and no synthetic empty text.
    const starts = payloads.filter((frame) => frame.type === "content_block_start");
    expect(starts.map((frame) => [frame.index, frame.content_block?.type])).toEqual([[0, "tool_use"]]);
    expect(starts.some((frame) => frame.content_block?.type === "text")).toBe(false);
    expect(starts.map((frame) => [frame.content_block?.type, frame.content_block?.name])).toEqual(
      bufferedBody.content.map((block) => [block["type"], block["name"]]),
    );
  });

  it("keeps a thinking-plus-tool turn at matching block indexes on both paths", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_think_tool",
        messageId: "msg_think_tool",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: true,
      },
      { kind: "reasoning_delta", text: "Weighing.", ordinal: 0 },
      { kind: "reasoning_end", text: "Weighing.", ordinal: 0 },
      { kind: "tool_calls", calls: [{ id: "toolu_think", name: "lookup", arguments: "{}" }] },
      { kind: "usage", usage: usage(6, 3) },
      { kind: "end", finishReason: "tool_calls", usage: usage(6, 3), messageId: "msg_think_tool" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      thinking: { type: "enabled", budget_tokens: 2_048 },
      messages: [{ role: "user", content: "Think and look it up" }],
      tools: [{ name: "lookup", input_schema: { type: "object" } }],
    });

    const buffered = await post(app, "/v1/messages", payload(false));
    const streamed = await post(app, "/v1/messages", payload(true));
    expect(buffered.statusCode).toBe(200);
    expect(streamed.statusCode).toBe(200);

    const bufferedBody = JSON.parse(buffered.body) as AnthropicResponseBody;
    expect(bufferedBody.content.map((block) => block["type"])).toEqual(["thinking", "tool_use"]);

    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const starts = payloads.filter((frame) => frame.type === "content_block_start");
    expect(starts.map((frame) => [frame.index, frame.content_block?.type])).toEqual([
      [0, "thinking"],
      [1, "tool_use"],
    ]);
  });

  it("emits no content block when the turn produced nothing", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_empty",
        messageId: "msg_empty",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "end", finishReason: "stop", usage: usage(2, 0), messageId: "msg_empty" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 8,
      stream,
      messages: [{ role: "user", content: "hi" }],
    });

    const buffered = await post(app, "/v1/messages", payload(false));
    const body = JSON.parse(buffered.body) as AnthropicResponseBody;
    expect(body.content).toEqual([]);
    expect(body.stop_reason).toBe("end_turn");

    const streamed = await post(app, "/v1/messages", payload(true));
    expect(streamed.statusCode).toBe(200);
    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    expect(payloads.some((frame) => frame.type === "content_block_start")).toBe(false);
    expect(payloads.at(-1)?.type).toBe("message_stop");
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

  it("honours stop_sequences identically on the buffered and streamed paths", async () => {
    // The sequence is split across deltas on purpose: "hello E" + "ND wor" + "ld".
    // Session consequence: generation is *not* interrupted, so the upstream turn
    // completes and the sticky record keeps the caller's input prefix. A client
    // that replays the conversation containing the truncated assistant text sends
    // a different prefix, which fails `acquire()`'s prefix check, so the session
    // is not reused; concurrent work on that session is never disturbed.
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_stop",
        messageId: "msg_stop",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "text_delta", text: "hello E", ordinal: 0 },
      { kind: "text_delta", text: "ND wor", ordinal: 0 },
      { kind: "text_delta", text: "ld", ordinal: 0 },
      { kind: "usage", usage: usage(5, 4) },
      { kind: "end", finishReason: "stop", usage: usage(5, 4), messageId: "msg_stop" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      stop_sequences: ["END"],
      messages: [{ role: "user", content: "Say something" }],
    });

    const buffered = await post(app, "/v1/messages", payload(false));
    expect(buffered.statusCode).toBe(200);
    const body = JSON.parse(buffered.body) as AnthropicResponseBody;
    expect(body.content).toEqual([{ type: "text", text: "hello " }]);
    expect(body.stop_reason).toBe("stop_sequence");
    expect(body.stop_sequence).toBe("END");
    // The upstream turn still ran to completion, so `usage` counts every token it
    // produced, including the text after the stop sequence.
    expect(body.usage.output_tokens).toBe(4);

    const streamed = await post(app, "/v1/messages", payload(true));
    expect(streamed.statusCode).toBe(200);
    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const visible = payloads
      .filter((frame) => frame.delta?.type === "text_delta")
      .map((frame) => frame.delta?.text ?? "")
      .join("");
    expect(visible).toBe("hello ");
    expect(visible).not.toContain("END");
    const messageDelta = payloads.find((frame) => frame.type === "message_delta");
    expect(messageDelta?.delta?.stop_reason).toBe("stop_sequence");
    expect(messageDelta?.delta?.stop_sequence).toBe("END");
    // Shared-helper invariant: the streamed text equals the buffered text.
    expect(visible).toBe(body.content[0]?.["text"]);
  });

  it("leaves text untouched when no stop sequence matches", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_nostop",
        messageId: "msg_nostop",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "text_delta", text: "hello ", ordinal: 0 },
      { kind: "text_delta", text: "world", ordinal: 0 },
      { kind: "usage", usage: usage(3, 2) },
      { kind: "end", finishReason: "stop", usage: usage(3, 2), messageId: "msg_nostop" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      stop_sequences: ["END"],
      messages: [{ role: "user", content: "Say something" }],
    });

    const buffered = await post(app, "/v1/messages", payload(false));
    const body = JSON.parse(buffered.body) as AnthropicResponseBody;
    expect(body.content).toEqual([{ type: "text", text: "hello world" }]);
    expect(body.stop_reason).toBe("end_turn");
    expect(body.stop_sequence).toBeNull();

    const streamed = await post(app, "/v1/messages", payload(true));
    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const visible = payloads
      .filter((frame) => frame.delta?.type === "text_delta")
      .map((frame) => frame.delta?.text ?? "")
      .join("");
    // A withheld suffix that never completes a sequence must still be flushed.
    expect(visible).toBe("hello world");
    expect(visible).toBe(body.content[0]?.["text"]);
  });

  it("shares one stop-sequence helper between both paths", () => {
    // Unmatched: a suffix that never completes a sequence is released, so the
    // text is unchanged.
    expect(truncateAtStopSequence("hello E", ["END"])).toEqual({ text: "hello E", stopSequence: null });
    expect(truncateAtStopSequence("keep", [])).toEqual({ text: "keep", stopSequence: null });
    // Matched: everything from the sequence onwards is dropped.
    expect(truncateAtStopSequence("hello END world", ["END"])).toEqual({ text: "hello ", stopSequence: "END" });
    expect(truncateAtStopSequence("a EN D", ["EN"])).toEqual({ text: "a ", stopSequence: "EN" });
  });

  it("ignores an empty stop sequence", async () => {
    const capture: { request?: InternalRequest } = {};
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_empty_stop",
        messageId: "msg_empty_stop",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "text_delta", text: "hello END world", ordinal: 0 },
      { kind: "usage", usage: usage(3, 4) },
      { kind: "end", finishReason: "stop", usage: usage(3, 4), messageId: "msg_empty_stop" },
    ];
    const { app } = await serverWith({
      script: () => events,
      onRun: (request) => {
        capture.request = request;
      },
    });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      stop_sequences: [""],
      messages: [{ role: "user", content: "Say something" }],
    });

    expect(response.statusCode).toBe(200);
    const body = JSON.parse(response.body) as AnthropicResponseBody;
    expect(body.content).toEqual([{ type: "text", text: "hello END world" }]);
    expect(body.stop_reason).toBe("end_turn");
    expect(body.stop_sequence).toBeNull();
    // The empty entry never reaches the internal request, so it cannot match at
    // position 0.
    expect(capture.request?.stop).toBeUndefined();
  });

  it("never truncates reasoning or tool arguments at a stop sequence", async () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_stop_scope",
        messageId: "msg_stop_scope",
        model: CANONICAL_MODEL,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: true,
      },
      { kind: "reasoning_delta", text: "thinking END here", ordinal: 0 },
      { kind: "reasoning_end", text: "thinking END here", ordinal: 0 },
      { kind: "text_delta", text: "hello ", ordinal: 0 },
      { kind: "tool_calls", calls: [{ id: "toolu_arg", name: "lookup", arguments: '{"q":"END"}' }] },
      { kind: "usage", usage: usage(4, 5) },
      { kind: "end", finishReason: "tool_calls", usage: usage(4, 5), messageId: "msg_stop_scope" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      thinking: { type: "enabled", budget_tokens: 2_048 },
      stop_sequences: ["END"],
      messages: [{ role: "user", content: "Think and look it up" }],
      tools: [{ name: "lookup", input_schema: { type: "object" } }],
    });

    const buffered = await post(app, "/v1/messages", payload(false));
    const body = JSON.parse(buffered.body) as AnthropicResponseBody;
    expect(body.content[0]?.["thinking"]).toBe("thinking END here");
    expect(body.content[1]).toEqual({ type: "text", text: "hello " });
    expect(body.content[2]).toEqual({ type: "tool_use", id: "toolu_arg", name: "lookup", input: { q: "END" } });
    expect(body.stop_reason).toBe("tool_use");
    expect(body.stop_sequence).toBeNull();

    const streamed = await post(app, "/v1/messages", payload(true));
    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    expect(payloads.find((frame) => frame.delta?.type === "thinking_delta")?.delta?.thinking).toBe(
      "thinking END here",
    );
    expect(payloads.find((frame) => frame.delta?.type === "input_json_delta")?.delta?.partial_json).toBe(
      '{"q":"END"}',
    );
    const visible = payloads
      .filter((frame) => frame.delta?.type === "text_delta")
      .map((frame) => frame.delta?.text ?? "")
      .join("");
    expect(visible).toBe("hello ");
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
    expect(body.x_opencode).toEqual({ estimated: true, method: "mixed" });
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

// ------------------------------------------------------------------ A2-A13 ---

const START: CompletionEvent = {
  kind: "start",
  sessionId: "ses_hardening",
  messageId: "msg_hardening",
  model: CANONICAL_MODEL,
  agent: "build",
  reusedSession: false,
  reasoningEnabled: false,
};

describe("max_tokens validation (A5)", () => {
  it("rejects 0 and negative values on both endpoints", async () => {
    const { app } = await serverWith();
    for (const maxTokens of [0, -5]) {
      const messages = await post(app, "/v1/messages", {
        model: MODEL,
        max_tokens: maxTokens,
        messages: [{ role: "user", content: "hi" }],
      });
      expect(messages.statusCode).toBe(400);
      const error = JSON.parse(messages.body) as AnthropicErrorBody;
      expect(error.type).toBe("error");
      expect(error.error.type).toBe("invalid_request_error");
      expect(error.error.message).toContain("max_tokens");

      const count = await post(app, "/v1/messages/count_tokens", {
        model: MODEL,
        max_tokens: maxTokens,
        messages: [{ role: "user", content: "hi" }],
      });
      expect(count.statusCode).toBe(400);
      expect((JSON.parse(count.body) as AnthropicErrorBody).error.message).toContain("max_tokens");
    }
  });
});

describe("failed and cancelled turns (A6)", () => {
  const events: CompletionEvent[] = [
    START,
    { kind: "text_delta", text: "partial answer", ordinal: 0 },
    { kind: "end", finishReason: "error", usage: usage(3, 1), messageId: "msg_hardening" },
  ];

  it("reports a failed buffered turn as 502 api_error instead of end_turn", async () => {
    const { app } = await serverWith({ script: () => events });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 8,
      messages: [{ role: "user", content: "hi" }],
    });

    expect(response.statusCode).toBe(502);
    const error = JSON.parse(response.body) as AnthropicErrorBody;
    expect(error.type).toBe("error");
    expect(error.error.type).toBe("api_error");
    expect(error.error.message).toContain("failed");
  });

  it("reports a failed streamed turn as a terminal error event", async () => {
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
    expect(payload.error.type).toBe("api_error");

    // The text the step already delivered stays real content, and every block
    // the turn opened has to be closed: returning early left the block dangling,
    // so an SDK that assembles the message on `content_block_stop` never
    // finished it.
    const frameEvents = frames.map((frame) => frame.event);
    expect(frameEvents.filter((event) => event?.startsWith("content_block") === true)).toEqual([
      "content_block_start",
      "content_block_delta",
      "content_block_stop",
    ]);
    const closing = frames.find((frame) => frame.event === "content_block_stop");
    expect(JSON.parse(closing?.data ?? "{}")).toMatchObject({ type: "content_block_stop", index: 0 });
    expect(frameEvents).not.toContain("message_delta");
    expect(frameEvents).not.toContain("message_stop");
  });

  it("keeps `cancelled` as end_turn but flags it as interrupted on both paths", async () => {
    const cancelled: CompletionEvent[] = [
      START,
      { kind: "text_delta", text: "stopped early", ordinal: 0 },
      { kind: "end", finishReason: "cancelled", usage: usage(4, 2), messageId: "msg_hardening" },
    ];
    const { app } = await serverWith({ script: () => cancelled });

    const buffered = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 8,
      messages: [{ role: "user", content: "hi" }],
    });
    expect(buffered.statusCode).toBe(200);
    const body = JSON.parse(buffered.body) as AnthropicResponseBody;
    expect(body.stop_reason).toBe("end_turn");
    expect(body.x_opencode["interrupted"]).toBe(true);

    const streamed = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 8,
      stream: true,
      messages: [{ role: "user", content: "hi" }],
    });
    const payloads = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const messageDelta = payloads.find((frame) => frame.type === "message_delta");
    expect(messageDelta?.delta?.stop_reason).toBe("end_turn");
    expect(messageDelta?.x_opencode?.interrupted).toBe(true);
  });
});

describe("disable_parallel_tool_use (A9)", () => {
  const tools = [{ name: "lookup", input_schema: { type: "object" } }];

  it("reaches the bridge as parallelToolCalls: false", async () => {
    const capture: { request?: InternalRequest } = {};
    const { app } = await serverWith({ onRun: (request) => (capture.request = request) });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 8,
      messages: [{ role: "user", content: "look it up" }],
      tools,
      tool_choice: { type: "auto", disable_parallel_tool_use: true },
    });

    expect(response.statusCode).toBe(200);
    expect(capture.request?.parallelToolCalls).toBe(false);
  });

  it("leaves parallel tool calls enabled when the flag is absent", async () => {
    const capture: { request?: InternalRequest } = {};
    const { app } = await serverWith({ onRun: (request) => (capture.request = request) });

    await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 8,
      messages: [{ role: "user", content: "look it up" }],
      tools,
      tool_choice: { type: "auto" },
    });

    expect(capture.request?.parallelToolCalls).not.toBe(false);
  });
});

// -------------------------------------------------- streamed content blocks ---

/** Canonical view of one streamed content block, keyed by its announced index. */
interface StreamedBlock {
  type: string;
  content: unknown;
}

/**
 * Rebuild the `content[]` a streaming client assembles from the SSE frames:
 * block starts announce each index, deltas fill it, `content_block_stop` closes
 * it. Tool input is normalised the same way `renderAnthropicMessage()` does, so
 * it can be compared with the buffered payload verbatim.
 */
function streamedContentBlocks(frames: StreamFrame[]): Map<number, StreamedBlock> {
  const blocks = new Map<number, StreamedBlock>();
  const partialJson = new Map<number, string>();
  for (const frame of frames) {
    switch (frame.type) {
      case "content_block_start": {
        expect(frame.index, "every content_block_start must carry an index").toBeTypeOf("number");
        const block = frame.content_block ?? {};
        const view: StreamedBlock = { type: block.type ?? "", content: {} };
        if (block.type === "thinking") view.content = "";
        else if (block.type === "text") view.content = "";
        else if (block.type === "tool_use") {
          view.content = {};
          partialJson.set(frame.index ?? 0, "");
        }
        blocks.set(frame.index ?? 0, view);
        break;
      }
      case "content_block_delta": {
        const index = frame.index ?? 0;
        const view = blocks.get(index);
        expect(view, `content_block_delta for index ${index} must follow its content_block_start`).toBeDefined();
        if (view === undefined) break;
        if (frame.delta?.type === "text_delta") view.content = `${String(view.content)}${frame.delta.text ?? ""}`;
        else if (frame.delta?.type === "thinking_delta") {
          view.content = `${String(view.content)}${frame.delta.thinking ?? ""}`;
        } else if (frame.delta?.type === "input_json_delta" && view.type === "tool_use") {
          partialJson.set(index, `${partialJson.get(index) ?? ""}${frame.delta.partial_json ?? ""}`);
        }
        break;
      }
      case "content_block_stop": {
        const index = frame.index ?? 0;
        const view = blocks.get(index);
        if (view?.type === "tool_use") {
          view.content = JSON.parse(partialJson.get(index) ?? "{}") as unknown;
        }
        break;
      }
      default:
        break;
    }
  }
  return blocks;
}

function anthropicResponse(response: { body: string }): AnthropicResponseBody {
  return JSON.parse(response.body) as AnthropicResponseBody;
}

/** One content block in the same shape for a buffered body and a stream. */
interface ContentBlockView {
  type: string;
  content: unknown;
}

function bufferedBlockViews(body: AnthropicResponseBody): ContentBlockView[] {
  return body.content.map((block) => ({
    type: String(block["type"]),
    content:
      block["type"] === "thinking"
        ? block["thinking"]
        : block["type"] === "text"
          ? block["text"]
          : block["input"],
  }));
}

function streamedBlockViews(blocks: Map<number, StreamedBlock>): ContentBlockView[] {
  return [...blocks.entries()]
    .sort(([left], [right]) => left - right)
    .map(([, block]) => ({ type: block.type, content: block.content }));
}

describe("streamed content blocks (P-22, P-23)", () => {
  it("keeps thinking before text when the provider emits its reasoning first", async () => {
    // Upstream emits the thinking deltas before the answer. Both paths must
    // announce the same blocks in the same order: `thinking` at index 0, `text`
    // at index 1 (P-22). The indexes are fixed when a block is announced and
    // never recomputed when a later block opens.
    const events: CompletionEvent[] = [
      { ...START, reasoningEnabled: true },
      { kind: "reasoning_delta", text: "Let me think.", ordinal: 0 },
      { kind: "reasoning_end", text: "Let me think.", ordinal: 0 },
      { kind: "text_delta", text: "Answer ", ordinal: 0 },
      { kind: "text_delta", text: "first.", ordinal: 0 },
      { kind: "end", finishReason: "stop", usage: usage(4, 6), messageId: "msg_hardening" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      thinking: { type: "enabled", budget_tokens: 2_048 },
      messages: [{ role: "user", content: "think first" }],
    });

    const streamed = await post(app, "/v1/messages", payload(true));
    const buffered = await post(app, "/v1/messages", payload(false));
    expect(streamed.statusCode).toBe(200);
    expect(buffered.statusCode).toBe(200);

    const frames = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const blocks = streamedContentBlocks(frames);
    const views = streamedBlockViews(blocks);
    // Announced indexes are contiguous from 0 and never reused.
    expect([...blocks.keys()].sort((left, right) => left - right)).toEqual([0, 1]);
    expect(views.map((view) => view.type)).toEqual(["thinking", "text"]);

    const bufferedBody = anthropicResponse(buffered);
    expect(views).toEqual(bufferedBlockViews(bufferedBody));
  });

  it("streams text as it arrives instead of withholding it for block order", async () => {
    // A text-only turn on a thinking-enabled request used to hold the text back
    // until the turn ended (to know whether a `thinking` block would still
    // arrive), which turned a streamed answer into one burst. Each delta must
    // reach the client as its own frame.
    const events: CompletionEvent[] = [
      { ...START, reasoningEnabled: true },
      { kind: "text_delta", text: "Answer ", ordinal: 0 },
      { kind: "text_delta", text: "first.", ordinal: 0 },
      { kind: "end", finishReason: "stop", usage: usage(4, 6), messageId: "msg_hardening" },
    ];
    const { app } = await serverWith({ script: () => events });
    const streamed = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      stream: true,
      thinking: { type: "enabled", budget_tokens: 2_048 },
      messages: [{ role: "user", content: "answer" }],
    });
    expect(streamed.statusCode).toBe(200);

    const frames = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const textDeltas = frames.filter(
      (frame) => frame.type === "content_block_delta" && frame.delta?.type === "text_delta",
    );
    expect(textDeltas.map((frame) => frame.delta?.text)).toEqual(["Answer ", "first."]);
  });

  it("reports every tool call the buffered route carries after a stop-sequence match", async () => {
    // The stop sequence truncates the visible *text* only: the buffered body
    // still returns the tool call the model requested after it, so the stream
    // must announce it too (P-23).
    const events: CompletionEvent[] = [
      START,
      { kind: "text_delta", text: "hello END world", ordinal: 0 },
      { kind: "tool_calls", calls: [{ id: "toolu_after_stop", name: "lookup", arguments: '{"q":"after"}' }] },
      { kind: "usage", usage: usage(3, 6) },
      { kind: "end", finishReason: "tool_calls", usage: usage(3, 6), messageId: "msg_hardening" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      stop_sequences: ["END"],
      messages: [{ role: "user", content: "look it up" }],
      tools: [{ name: "lookup", input_schema: { type: "object" } }],
    });

    const streamed = await post(app, "/v1/messages", payload(true));
    const buffered = await post(app, "/v1/messages", payload(false));
    expect(streamed.statusCode).toBe(200);
    expect(buffered.statusCode).toBe(200);

    const bufferedBody = anthropicResponse(buffered);
    const bufferedViews = bufferedBlockViews(bufferedBody);
    expect(bufferedViews).toEqual([
      { type: "text", content: "hello " },
      { type: "tool_use", content: { q: "after" } },
    ]);

    const frames = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const blocks = streamedContentBlocks(frames);
    // Announced indexes are contiguous from 0 and the block list matches the
    // buffered `content[]` exactly.
    expect([...blocks.keys()].sort((left, right) => left - right)).toEqual([0, 1]);
    expect(streamedBlockViews(blocks)).toEqual(bufferedViews);

    const messageDelta = frames.find((frame) => frame.type === "message_delta");
    expect(messageDelta?.delta?.stop_reason).toBe("stop_sequence");
    expect(messageDelta?.delta?.stop_sequence).toBe("END");
  });
});

describe("stop-sequence scan cost (P-24)", () => {
  it("streams a many-delta near-match in bounded time, with linear scanned work", async () => {
    // The filter holds back only `longest sequence - 1` characters and re-scans
    // that bounded window on every delta. It used to walk every suffix length of
    // the pending text and slice at each step, so a tail that shared a prefix
    // with a sequence cost O(longest^2) per delta: at the documented
    // 256-character cap that is ~65k character operations for *every* delta,
    // because the near-match below ends in "b" and no suffix of it is a prefix
    // of the sequence, so the walk had to try every length before giving up.
    // 20 000 such deltas cost ~1.4 s against the previous implementation, while
    // the bounded rule scans a constant window and stays in the tens of ms.
    const sequence = "a".repeat(MAX_STOP_SEQUENCE_LENGTH);
    const delta = `${"a".repeat(MAX_STOP_SEQUENCE_LENGTH - 1)}b`;
    const deltas = 20_000;
    const events: CompletionEvent[] = [
      START,
      ...Array.from({ length: deltas }, (): CompletionEvent => ({ kind: "text_delta", text: delta, ordinal: 0 })),
      { kind: "usage", usage: usage(1, 1) },
      { kind: "end", finishReason: "stop", usage: usage(1, 1), messageId: "msg_hardening" },
    ];
    const { app } = await serverWith({ script: () => events });

    const started = performance.now();
    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      stream: true,
      stop_sequences: [sequence],
      messages: [{ role: "user", content: "say a lot of a" }],
    });
    const elapsed = performance.now() - started;

    expect(response.statusCode).toBe(200);
    const frames = parseSse(response.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const visible = frames
      .filter((frame) => frame.delta?.type === "text_delta")
      .map((frame) => frame.delta?.text ?? "")
      .join("");
    // No match, so the held tail is released unchanged.
    expect(visible).toBe(delta.repeat(deltas));
    // ~1.4 s with the per-delta suffix walk; a per-delta quadratic scan cannot
    // pass this bound while every allowed sequence is at most 256 characters.
    expect(elapsed).toBeLessThan(1_000);
  });
});

describe("thinking.effort (A12)", () => {
  it("is no longer stripped from the thinking block", async () => {
    const capture: { request?: InternalRequest } = {};
    const { app } = await serverWith({ onRun: (request) => (capture.request = request) });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 8,
      messages: [{ role: "user", content: "think hard" }],
      thinking: { type: "enabled", effort: "high" },
    });

    expect(response.statusCode).toBe(200);
    expect(capture.request?.reasoning?.enabled).toBe(true);
    expect(capture.request?.reasoning?.effort).toBe("high");
  });
});

describe("streamed usage (A13)", () => {
  it("keeps message_start at zero and reports the totals in message_delta", async () => {
    const turnUsage = usage(10, 3, 5);
    const events: CompletionEvent[] = [
      { ...START, reasoningEnabled: true },
      { kind: "text_delta", text: "Answer.", ordinal: 0 },
      { kind: "usage", usage: turnUsage },
      { kind: "end", finishReason: "stop", usage: turnUsage, messageId: "msg_hardening" },
    ];
    const { app } = await serverWith({ script: () => events });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      messages: [{ role: "user", content: "count" }],
    });

    const streamed = await post(app, "/v1/messages", payload(true));
    const buffered = await post(app, "/v1/messages", payload(false));
    expect(streamed.statusCode).toBe(200);
    expect(buffered.statusCode).toBe(200);

    const frames = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const messageStart = frames.find((frame) => frame.type === "message_start");
    // All four usage fields are present on the opening frame: the official SDK
    // types the two cache counters as non-optional, and the closing
    // `message_delta` already carries them.
    expect(messageStart?.message?.usage).toEqual({
      input_tokens: 0,
      output_tokens: 0,
      cache_creation_input_tokens: 0,
      cache_read_input_tokens: 0,
    });

    const messageDelta = frames.find((frame) => frame.type === "message_delta");
    const bufferedBody = JSON.parse(buffered.body) as AnthropicResponseBody;
    expect(messageDelta?.usage).toEqual({
      input_tokens: bufferedBody.usage["input_tokens"],
      output_tokens: bufferedBody.usage["output_tokens"],
      cache_creation_input_tokens: bufferedBody.usage["cache_creation_input_tokens"],
      cache_read_input_tokens: bufferedBody.usage["cache_read_input_tokens"],
    });
  });
});

describe("rate limiting (A2)", () => {
  it("answers 429 with retry-after for the limited key and leaves another key unaffected", async () => {
    const { app } = await serverWith({
      config: { apiKeys: ["test-key", "second-key"], rateLimitRpm: 2, rateLimitBurst: 2 },
    });
    const body = { model: MODEL, max_tokens: 8, messages: [{ role: "user", content: "hi" }] };
    const headers = { ...AUTH, "content-type": "application/json" };

    const first = await app.inject({ method: "POST", url: "/v1/messages", headers, payload: body });
    const second = await app.inject({ method: "POST", url: "/v1/messages", headers, payload: body });
    expect(first.statusCode).toBe(200);
    expect(second.statusCode).toBe(200);

    const limited = await app.inject({ method: "POST", url: "/v1/messages", headers, payload: body });
    expect(limited.statusCode).toBe(429);
    expect(Number(limited.headers["retry-after"])).toBeGreaterThanOrEqual(1);
    const error = JSON.parse(limited.body) as AnthropicErrorBody;
    expect(error.error.type).toBe("rate_limit_error");

    const other = await app.inject({
      method: "POST",
      url: "/v1/messages",
      headers: { authorization: "Bearer second-key", "content-type": "application/json" },
      payload: body,
    });
    expect(other.statusCode).toBe(200);
  });
});

describe("thinking validation (COR-04)", () => {
  const base = { model: MODEL, max_tokens: 8, messages: [{ role: "user", content: "think" }] };

  it("rejects `type: \"enabled\"` without a budget_tokens", async () => {
    const { app } = await serverWith();

    const response = await post(app, "/v1/messages", { ...base, thinking: { type: "enabled" } });

    expect(response.statusCode).toBe(400);
    const error = JSON.parse(response.body) as AnthropicErrorBody;
    expect(error.type).toBe("error");
    expect(error.error.type).toBe("invalid_request_error");
    expect(error.error.message).toContain("budget_tokens");
  });

  it("rejects a negative or fractional budget_tokens", async () => {
    const { app } = await serverWith();

    for (const budget_tokens of [-1, 0.5]) {
      const response = await post(app, "/v1/messages", {
        ...base,
        thinking: { type: "enabled", budget_tokens },
      });
      expect(response.statusCode, `budget_tokens ${budget_tokens} must be rejected`).toBe(400);
      const error = JSON.parse(response.body) as AnthropicErrorBody;
      expect(error.error.type).toBe("invalid_request_error");
      expect(error.error.message).toContain("budget_tokens");
    }
  });

  it("reports the invalid_request code and the thinking.budget_tokens param", async () => {
    // The Anthropic wire error body carries no `code`/`param`, so the internal
    // contract is pinned through the normaliser itself.
    const request = { model: MODEL, max_tokens: 8, messages: [{ role: "user", content: "think" }] };
    for (const thinking of [{ type: "enabled" }, { type: "enabled", budget_tokens: -1 }, { type: "enabled", budget_tokens: 0.5 }]) {
      // The schema rejects the budget cases synchronously and the normaliser
      // rejects the missing-budget case; the async wrapper covers both.
      await expect(
        (async () =>
          toInternalRequest(parseAnthropicMessagesBody({ ...request, thinking }), {
            ctx: createTestContext(),
            model: MODEL,
          }))(),
      ).rejects.toMatchObject({ code: "invalid_request", param: "thinking.budget_tokens" });
    }
  });

  it("still accepts an explicit budget, the disabled form and the effort alias", async () => {
    const { app } = await serverWith();

    for (const thinking of [
      { type: "enabled", budget_tokens: 2_048 },
      { type: "disabled" },
      { type: "enabled", effort: "high" },
    ]) {
      const response = await post(app, "/v1/messages", { ...base, thinking });
      expect(response.statusCode, `${JSON.stringify(thinking)} must be accepted`).toBe(200);
    }
  });

  it("rejects a budget above OPENCODE_MAX_THINKING_BUDGET_TOKENS and accepts it without the cap", async () => {
    // The budget is consumed only as an effort bucket, so without the cap an
    // absurd figure is silently treated as `max` and perturbs the session key.
    const capped = await serverWith({ config: { maxThinkingBudgetTokens: 4_096 } });
    const over = await post(capped.app, "/v1/messages", {
      ...base,
      thinking: { type: "enabled", budget_tokens: 100_000_000 },
    });
    expect(over.statusCode).toBe(400);
    const error = JSON.parse(over.body) as AnthropicErrorBody;
    expect(error.error.type).toBe("invalid_request_error");
    expect(error.error.message).toContain("thinking.budget_tokens");

    // At or below the cap is still accepted on the capped deployment.
    const within = await post(capped.app, "/v1/messages", {
      ...base,
      thinking: { type: "enabled", budget_tokens: 4_096 },
    });
    expect(within.statusCode).toBe(200);

    // The default (`0`) keeps the previous accept-anything behaviour.
    const uncapped = await serverWith();
    const huge = await post(uncapped.app, "/v1/messages", {
      ...base,
      thinking: { type: "enabled", budget_tokens: 100_000_000 },
    });
    expect(huge.statusCode).toBe(200);
  });
});

describe("empty message content (COR-05)", () => {
  it("rejects a request whose messages all yield nothing", async () => {
    const { app } = await serverWith();

    for (const messages of [
      [{ role: "user", content: [] }],
      [{ role: "user", content: [{ type: "text", text: "" }] }],
      [{ role: "assistant", content: [] }],
      // The literal string form is the same case: an empty turn must not become
      // an empty prompt with a 200.
      [{ role: "user", content: "" }],
      [{ role: "user", content: "   " }],
    ]) {
      const response = await post(app, "/v1/messages", { model: MODEL, max_tokens: 8, messages });
      expect(response.statusCode, `${JSON.stringify(messages)} must be rejected`).toBe(400);
      const error = JSON.parse(response.body) as AnthropicErrorBody;
      expect(error.error.type).toBe("invalid_request_error");
      expect(error.error.message).toContain("At least one message");
    }
  });

  it("reports the invalid_request code and the messages param", async () => {
    const body = parseAnthropicMessagesBody({
      model: MODEL,
      max_tokens: 8,
      messages: [{ role: "user", content: [] }],
    });
    await expect(
      toInternalRequest(body, { ctx: createTestContext(), model: MODEL }),
    ).rejects.toMatchObject({
      code: "invalid_request",
      param: "messages",
    });
  });

  it("still accepts a message carrying only an image or only a tool result", async () => {
    const { app } = await serverWith();

    const image = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 8,
      messages: [
        {
          role: "user",
          content: [{ type: "image", source: { type: "base64", media_type: "image/png", data: PNG_1X1 } }],
        },
      ],
    });
    expect(image.statusCode).toBe(200);

    const toolResult = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 8,
      messages: [{ role: "user", content: [{ type: "tool_result", tool_use_id: "toolu_1", content: "done" }] }],
    });
    expect(toolResult.statusCode).toBe(200);
  });
});

describe("the ignored generation knobs on /v1/messages (P-16)", () => {
  it("names the knobs it cannot apply on the buffered payload", async () => {
    const { app } = await serverWith({ script: (request) => defaultScript(request) });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 128,
      temperature: 0.4,
      top_p: 0.9,
      messages: [{ role: "user", content: "hi" }],
    });

    expect(response.statusCode).toBe(200);
    const body = JSON.parse(response.body) as AnthropicResponseBody;
    expect(body.x_opencode["unapplied"]).toEqual(["temperature", "top_p", "max_tokens"]);
  });

  it("names them on the message_start frame of a streamed turn", async () => {
    const { app } = await serverWith({ script: (request) => defaultScript(request) });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 128,
      temperature: 0.4,
      stream: true,
      messages: [{ role: "user", content: "hi" }],
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSse(response.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const start = frames.find((frame) => frame.type === "message_start");
    expect(start?.message?.x_opencode?.unapplied).toEqual(["temperature", "max_tokens"]);
  });

  it("reports the provider cost on the buffered payload and the closing frame", async () => {
    const withCost = (request: InternalRequest): CompletionEvent[] => [
      ...defaultScript(request).slice(0, -1),
      {
        kind: "end",
        finishReason: "stop",
        usage: usage(12, 4),
        messageId: "msg_test",
        cost: 0.125,
      },
    ];
    const { app } = await serverWith({ script: withCost });

    const buffered = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 128,
      messages: [{ role: "user", content: "hi" }],
    });
    expect((JSON.parse(buffered.body) as AnthropicResponseBody).x_opencode["cost"]).toBe(0.125);

    const streamed = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 128,
      stream: true,
      messages: [{ role: "user", content: "hi" }],
    });
    const frames = parseSse(streamed.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const delta = frames.find((frame) => frame.type === "message_delta");
    expect(delta?.x_opencode?.cost).toBe(0.125);
    // A turn with no reported cost adds nothing.
    const plain = await serverWith({ script: (request) => defaultScript(request) });
    const noCost = await post(plain.app, "/v1/messages", {
      model: MODEL,
      max_tokens: 128,
      messages: [{ role: "user", content: "hi" }],
    });
    expect((JSON.parse(noCost.body) as AnthropicResponseBody).x_opencode["cost"]).toBeUndefined();
  });
});
