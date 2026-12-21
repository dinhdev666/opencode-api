/**
 * `POST /v1/messages/count_tokens` estimate tests.
 *
 * The endpoint only estimates (`characters / 4`); these tests pin what the
 * estimate must charge. In particular the tool-bridge instructions that
 * `buildPrompt` prepends to the real turn, which the conversation and tool
 * schema parts alone do not cover.
 */
import type { FastifyInstance } from "fastify";
import { afterEach, describe, expect, it } from "vitest";

import { createToolBridge } from "../src/adapter/common/tools.js";
import { estimateConversationTokens, estimateTokens } from "../src/adapter/common/usage.js";
import {
  estimateMediaTokens,
  parseAnthropicCountTokensBody,
  toInternalRequest,
} from "../src/adapter/anthropic/messages.js";
import { createMediaBudget } from "../src/media/resolve.js";
import { buildServer } from "../src/server.js";
import type { ToolDefinition } from "../src/types/internal.js";
import { createTestContext } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "deepseek-v4.1-flash-free";
/** 1x1 PNG, matching the fixture used by the messages tests. */
const PNG_1X1 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

const apps: FastifyInstance[] = [];

afterEach(async () => {
  await Promise.all(apps.splice(0).map((app) => app.close()));
});

async function server(): Promise<FastifyInstance> {
  const app = await buildServer(createTestContext());
  apps.push(app);
  return app;
}

async function estimateInputTokens(app: FastifyInstance, payload: object): Promise<number> {
  const response = await app.inject({
    method: "POST",
    url: "/v1/messages/count_tokens",
    headers: { ...AUTH, "content-type": "application/json" },
    payload,
  });
  expect(response.statusCode).toBe(200);
  return (JSON.parse(response.body) as { input_tokens: number }).input_tokens;
}

describe("POST /v1/messages/count_tokens estimate", () => {
  it("reports the same x_opencode.unapplied list as /v1/messages for the same body", async () => {
    // Both endpoints share the request schema, so the generation knobs are inert
    // on both; the count response used to say nothing about them, which read as
    // "applied" to a caller that echoed its own settings.
    const app = await server();
    const payload = {
      model: MODEL,
      max_tokens: 64,
      messages: [{ role: "user", content: "hi" }],
      temperature: 0.4,
      top_p: 0.9,
    };

    const count = await app.inject({
      method: "POST",
      url: "/v1/messages/count_tokens",
      headers: { ...AUTH, "content-type": "application/json" },
      payload,
    });
    expect(count.statusCode).toBe(200);
    const counted = JSON.parse(count.body) as { x_opencode: { unapplied?: string[] } };

    const message = await app.inject({
      method: "POST",
      url: "/v1/messages",
      headers: { ...AUTH, "content-type": "application/json" },
      payload,
    });
    expect(message.statusCode).toBe(200);
    const answered = JSON.parse(message.body) as { x_opencode: { unapplied?: string[] } };

    expect(counted.x_opencode.unapplied).toEqual(["temperature", "top_p", "max_tokens"]);
    expect(counted.x_opencode.unapplied).toEqual(answered.x_opencode.unapplied);
  });

  it("charges the tool-bridge instructions when tools are declared", async () => {
    const app = await server();
    const messages = [{ role: "user", content: "hi" }];

    const withoutTools = await estimateInputTokens(app, { model: MODEL, messages });
    const withTools = await estimateInputTokens(app, {
      model: MODEL,
      messages,
      tools: [{ name: "noop", description: "Do nothing", input_schema: { type: "object", properties: {} } }],
    });

    const definition: ToolDefinition = {
      name: "noop",
      description: "Do nothing",
      parameters: { type: "object", properties: {} },
    };
    const instructions = createToolBridge([definition]).instructions;
    expect(instructions.length).toBeGreaterThan(0);
    expect(withTools - withoutTools).toBeGreaterThanOrEqual(instructions.length / 4);

    // Without tools the estimate is the conversation estimate alone: the single
    // "hi" message is 1 token plus the 4-token per-message overhead.
    expect(withoutTools).toBe(5);
  });

  it("does not charge the bridge or the tool schemas when tool_choice disables tool use", async () => {
    const app = await server();
    const messages = [{ role: "user", content: "hi" }];
    const tools = [{ name: "noop", description: "Do nothing", input_schema: { type: "object", properties: {} } }];

    const plain = await estimateInputTokens(app, { model: MODEL, messages });
    const auto = await estimateInputTokens(app, { model: MODEL, messages, tools });
    const disabled = await estimateInputTokens(app, {
      model: MODEL,
      messages,
      tools,
      tool_choice: { type: "none" },
    });

    expect(disabled).toBeLessThan(auto);
    // `buildPrompt` prepends neither the bridge instructions nor the schema
    // block when the bridge is inactive, so the estimate must not charge the
    // schemas either: it is the same prompt as the identical body without tools.
    expect(disabled).toBe(plain);
    expect(createToolBridge([{ name: "noop", description: "Do nothing", parameters: { type: "object" } }], "none").instructions).toBe("");
  });

  it("charges the no-parallel-tool-use instruction exactly like the real bridge (B-24)", async () => {
    const app = await server();
    const messages = [{ role: "user", content: "hi" }];
    const tools = [{ name: "noop", description: "Do nothing", input_schema: { type: "object", properties: {} } }];
    const definition: ToolDefinition = {
      name: "noop",
      description: "Do nothing",
      parameters: { type: "object", properties: {} },
    };

    const parallel = await estimateInputTokens(app, {
      model: MODEL,
      messages,
      tools,
      tool_choice: { type: "auto" },
    });
    const serial = await estimateInputTokens(app, {
      model: MODEL,
      messages,
      tools,
      tool_choice: { type: "auto", disable_parallel_tool_use: true },
    });

    const parallelInstructions = createToolBridge([definition], "auto", { parallelToolCalls: true }).instructions;
    const serialInstructions = createToolBridge([definition], "auto", { parallelToolCalls: false }).instructions;
    expect(serialInstructions.length).toBeGreaterThan(parallelInstructions.length);
    // `buildPrompt` prepends the serial instruction for this request, so the
    // estimate must charge exactly that line rather than the unchanged bridge.
    expect(serial - parallel).toBe(estimateTokens(serialInstructions) - estimateTokens(parallelInstructions));
    expect(serial - parallel).toBeGreaterThan(0);
  });

  it("keeps a media placeholder inside tool_result content without resolving it", async () => {
    const body = parseAnthropicCountTokensBody({
      model: MODEL,
      messages: [
        { role: "user", content: "Look it up" },
        { role: "assistant", content: [{ type: "tool_use", id: "toolu_1", name: "lookup", input: {} }] },
        {
          role: "user",
          content: [
            {
              type: "tool_result",
              tool_use_id: "toolu_1",
              content: [{ type: "image", source: { type: "base64", media_type: "image/png", data: PNG_1X1 } }],
            },
          ],
        },
      ],
    });

    const internal = await toInternalRequest(body, {
      ctx: createTestContext(),
      model: `opencode/${MODEL}`,
      resolveMedia: false,
    });

    const tool = internal.messages.at(-1);
    expect(tool?.role).toBe("tool");
    expect(tool?.text).toBe("[image: image/png]");
    // `count_tokens` never fetches or decodes media, so nothing is attached.
    expect(internal.messages.every((message) => (message.attachments ?? []).length === 0)).toBe(true);
  });

  it("keeps the resolved attachment when a later block is refused", async () => {
    // Guards the invariant the reassembly loop relies on: `resolveAttachments()`
    // reports an omission by batch index, and the block it belongs to must be the
    // only one skipped. The request therefore has to keep the inline block's bytes
    // *and* the refused block's placeholder — asserting only the attachment count
    // would accept a payload that dropped the resolved image and kept the
    // placeholder as its sole entry, which is exactly the shape a shifted index
    // produces. The single fetch slot (`maxAttachments: 1`) makes the second block
    // be refused before it is dialled.
    const body = parseAnthropicCountTokensBody({
      model: MODEL,
      messages: [
        {
          role: "user",
          content: [
            {
              type: "image",
              source: { type: "base64", media_type: "image/png", data: PNG_1X1 },
            },
            { type: "image", source: { type: "url", url: "http://127.0.0.1:1/never.png" } },
          ],
        },
      ],
    });

    const internal = await toInternalRequest(body, {
      ctx: createTestContext({
        config: { maxAttachments: 1, allowRemoteMediaUrls: true, allowPrivateMediaUrls: true },
      }),
      model: `opencode/${MODEL}`,
    });

    const user = internal.messages.find((message) => message.role === "user");
    expect(user?.attachments?.length).toBe(1);
    expect(user?.attachments?.[0]?.data).toBe(PNG_1X1);
    expect(user?.attachments?.[0]?.mime).toBe("image/png");
    // The refused block keeps its visible placeholder rather than vanishing.
    expect(user?.text).toBe("[image: 127.0.0.1:1/never.png]");
  });

  it("claims the attachment-count budget without decoding bytes (B-27)", async () => {
    const ctx = createTestContext({ config: { maxAttachments: 1 } });
    const app = await buildServer(ctx);
    apps.push(app);
    // 300_000 decoded bytes = 400 tokens at the documented 750 bytes/token.
    const largeImage = Buffer.alloc(300_000, 7).toString("base64");
    const placeholder = "[image: image/png]";
    const firstImage = { type: "image", source: { type: "base64", media_type: "image/png", data: largeImage } };
    const secondImage = { type: "image", source: { type: "base64", media_type: "image/png", data: largeImage } };
    const text = { type: "text", text: "Compare" };

    const single = await estimateInputTokens(app, {
      model: MODEL,
      messages: [{ role: "user", content: [text, firstImage] }],
    });
    const double = await estimateInputTokens(app, {
      model: MODEL,
      messages: [{ role: "user", content: [text, firstImage, secondImage] }],
    });

    // Only the admitted image costs media tokens; the omitted second block keeps
    // its placeholder and is charged as conversation text, exactly like the real
    // `/v1/messages` prompt that carries one attachment plus one placeholder.
    const placeholderDelta =
      estimateConversationTokens([`Compare\n\n${placeholder}\n\n${placeholder}`]) -
      estimateConversationTokens([`Compare\n\n${placeholder}`]);
    expect(double - single).toBe(placeholderDelta);

    const series = await ctx.metrics.registry.metrics();
    expect(series).toContain('opencode_api_attachment_omissions_total{reason="count"} 1');
  });

  it("admits top-level media before tool_result media in the estimate (B-27)", () => {
    // The real turn schedules top-level blocks first, then the media nested in a
    // `tool_result`; with one slot and declaration order reversed the estimate
    // would charge the nested 300_000-byte image (400 tokens) and omit the
    // 150_000-byte top-level one (200 tokens).
    const topLevel = Buffer.alloc(150_000, 1).toString("base64");
    const nested = Buffer.alloc(300_000, 2).toString("base64");
    const body = parseAnthropicCountTokensBody({
      model: MODEL,
      messages: [
        { role: "user", content: "Look it up" },
        { role: "assistant", content: [{ type: "tool_use", id: "toolu_1", name: "lookup", input: {} }] },
        {
          role: "user",
          content: [
            {
              type: "tool_result",
              tool_use_id: "toolu_1",
              content: [{ type: "image", source: { type: "base64", media_type: "image/png", data: nested } }],
            },
            { type: "image", source: { type: "base64", media_type: "image/png", data: topLevel } },
          ],
        },
      ],
    });

    const single = createMediaBudget({ maxCount: 1, maxBytes: 8_388_608 });
    expect(estimateMediaTokens(body, single)).toBe(200);

    const both = createMediaBudget({ maxCount: 2, maxBytes: 8_388_608 });
    expect(estimateMediaTokens(body, both)).toBe(600);
  });

  it("charges inline media by decoded size and reports mixed+media (A8)", async () => {
    const app = await server();
    // 150_000 decoded bytes: 200 tokens at the documented 750 bytes/token.
    const largeImage = Buffer.alloc(150_000, 7).toString("base64");

    const response = await app.inject({
      method: "POST",
      url: "/v1/messages/count_tokens",
      headers: { ...AUTH, "content-type": "application/json" },
      payload: {
        model: MODEL,
        messages: [
          {
            role: "user",
            content: [
              { type: "text", text: "Describe this" },
              { type: "image", source: { type: "base64", media_type: "image/png", data: largeImage } },
            ],
          },
        ],
      },
    });

    expect(response.statusCode).toBe(200);
    const body = JSON.parse(response.body) as { input_tokens: number; x_opencode: { method: string } };
    expect(body.x_opencode.method).toBe("mixed+media");
    expect(body.input_tokens).toBeGreaterThanOrEqual(200);

    // A text-only request stays exactly what it was before the media charge.
    expect(await estimateInputTokens(app, { model: MODEL, messages: [{ role: "user", content: "hi" }] })).toBe(5);
  });
});

interface AnthropicErrorBody {
  type: string;
  error: { type: string; message: string };
}

describe("POST /v1/messages/count_tokens media validation (P-19)", () => {
  async function appWithLimit(maxAttachmentBytes: number): Promise<FastifyInstance> {
    const app = await buildServer(createTestContext({ config: { maxAttachmentBytes } }));
    apps.push(app);
    return app;
  }

  function imageBody(source: Record<string, unknown>, extra: Record<string, unknown> = {}): object {
    return {
      model: MODEL,
      messages: [{ role: "user", content: [{ type: "image", source }] }],
      ...extra,
    };
  }

  async function post(app: FastifyInstance, payload: object): Promise<{ statusCode: number; body: string }> {
    const response = await app.inject({
      method: "POST",
      url: "/v1/messages/count_tokens",
      headers: { ...AUTH, "content-type": "application/json" },
      payload,
    });
    return { statusCode: response.statusCode, body: response.body };
  }

  it.each([
    ["an empty inline payload", ""],
    ["a non-base64 alphabet", "!!!"],
    ["a payload whose length cannot decode", "AAAAA"],
  ])("rejects %s that /v1/messages rejects", async (_label, data) => {
    const app = await server();
    // `count_tokens` never fetches or decodes media, so it used to answer 200
    // for a payload the real endpoint answers 400 `invalid_attachment` to.
    const response = await post(app, imageBody({ type: "base64", media_type: "image/png", data }));

    expect(response.statusCode).toBe(400);
    const error = JSON.parse(response.body) as AnthropicErrorBody;
    expect(error.error.type).toBe("invalid_request_error");
  });

  it("rejects an oversized encoded payload that /v1/messages rejects", async () => {
    const app = await appWithLimit(64);
    const data = "A".repeat(200);

    const response = await post(app, imageBody({ type: "base64", media_type: "image/png", data }));

    expect(response.statusCode).toBe(400);
    const error = JSON.parse(response.body) as AnthropicErrorBody;
    expect(error.error.type).toBe("invalid_request_error");
    expect(error.error.message).toContain("larger than");
  });

  it("rejects an empty data: URI in source.url that /v1/messages rejects", async () => {
    const app = await server();
    // A `data:` URI is accepted in `source.url` (P-14), so the count path must
    // validate the same inline payload the real turn would decode.
    const response = await post(app, imageBody({ type: "url", url: "data:image/png;base64," }));

    expect(response.statusCode).toBe(400);
    const error = JSON.parse(response.body) as AnthropicErrorBody;
    expect(error.error.type).toBe("invalid_request_error");
  });

  it("still answers 200 for a canonical inline payload", async () => {
    const app = await server();

    const response = await post(app, imageBody({ type: "base64", media_type: "image/png", data: PNG_1X1 }));

    expect(response.statusCode).toBe(200);
  });
});

/**
 * `assertEncodedSourceValid()` promises that a payload it accepts is exactly the
 * one the real turn would accept, because `count_tokens` validates the encoded
 * source instead of resolving it (P0-3). An empty data-URI payload used to be the
 * counter-example: the pre-check skipped the data-URI branch for an empty string
 * and never compared the non-base64 payload against zero decoded bytes, so
 * `count_tokens` answered 200 for a block `/v1/messages` refuses.
 */
describe("POST /v1/messages/count_tokens media parity (P0-3)", () => {
  async function status(app: FastifyInstance, url: string, payload: object): Promise<number> {
    const response = await app.inject({
      method: "POST",
      url,
      headers: { ...AUTH, "content-type": "application/json" },
      payload,
    });
    return response.statusCode;
  }

  it.each(["data:,", "data:;base64,", "data:text/plain,"])(
    "answers the same status as /v1/messages for a %s source",
    async (dataUri) => {
      const app = await server();
      // `max_tokens` is part of the real schema and is optional only for the
      // count path; sending it keeps `/v1/messages` past validation, so the
      // statuses under comparison are the media verdict, not a schema error.
      const payload = {
        model: MODEL,
        max_tokens: 16,
        messages: [{ role: "user", content: [{ type: "image", source: { type: "url", url: dataUri } }] }],
      };

      const counted = await status(app, "/v1/messages/count_tokens", payload);
      const turned = await status(app, "/v1/messages", payload);

      expect(counted).toBe(turned);
      // Both endpoints must refuse it: the payload decodes to zero bytes.
      expect(counted).toBe(400);
    },
  );

  it("answers the same status as /v1/messages for a source-less block", async () => {
    const app = await server();
    // An empty `url` is a `MediaSource` with no payload at all; the turn refuses
    // it as source-less, and the pre-check used to skip it entirely.
    const payload = {
      model: MODEL,
      max_tokens: 16,
      messages: [{ role: "user", content: [{ type: "image", source: { type: "url", url: "" } }] }],
    };

    const counted = await status(app, "/v1/messages/count_tokens", payload);
    const turned = await status(app, "/v1/messages", payload);

    expect(counted).toBe(turned);
    expect(counted).toBe(400);
  });
});
