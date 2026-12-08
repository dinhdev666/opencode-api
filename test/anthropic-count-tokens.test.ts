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
import { parseAnthropicCountTokensBody, toInternalRequest } from "../src/adapter/anthropic/messages.js";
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
