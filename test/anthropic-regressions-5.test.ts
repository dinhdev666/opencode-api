/**
 * Regression tests for accepted Anthropic-surface audit findings (round 5).
 *
 * Each `describe` block pins one finding id. The fixes already live in `src/`;
 * these tests fail against the pre-fix behaviour. Everything runs through the
 * scripted completion runner in `test/helpers/context.ts`, so no live OpenCode
 * server or network access is involved.
 */
import type { FastifyInstance } from "fastify";
import { afterEach, describe, expect, it } from "vitest";

import { createToolBridge } from "../src/adapter/common/tools.js";
import { estimateTokens } from "../src/adapter/common/usage.js";
import { buildServer } from "../src/server.js";
import type { ToolDefinition } from "../src/types/internal.js";
import { createTestContext, parseSse, type TestContextOptions } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "deepseek-v4.1-flash-free";

const apps: FastifyInstance[] = [];

afterEach(async () => {
  await Promise.all(apps.splice(0).map((app) => app.close()));
});

async function makeApp(options: TestContextOptions = {}): Promise<FastifyInstance> {
  const app = await buildServer(createTestContext(options));
  apps.push(app);
  return app;
}

async function post(
  app: FastifyInstance,
  url: string,
  payload: unknown,
): Promise<{ statusCode: number; body: string }> {
  const response = await app.inject({
    method: "POST",
    url,
    headers: { ...AUTH, "content-type": "application/json" },
    payload: payload as object,
  });
  return { statusCode: response.statusCode, body: response.body };
}

async function countTokens(app: FastifyInstance, payload: object): Promise<number> {
  const response = await post(app, "/v1/messages/count_tokens", payload);
  expect(response.statusCode).toBe(200);
  return (JSON.parse(response.body) as { input_tokens: number }).input_tokens;
}

interface AnthropicErrorBody {
  type: string;
  error: { type: string; message: string };
}

interface StreamFrame {
  type: string;
  message?: { x_opencode?: { unapplied?: string[] } };
  x_opencode?: { unapplied?: string[] };
}

describe("A1 service_tier is reported as unapplied on both paths", () => {
  it("lists service_tier alongside temperature and max_tokens, buffered", async () => {
    const app = await makeApp();

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      temperature: 0.5,
      service_tier: "standard_only",
      messages: [{ role: "user", content: "hi" }],
    });

    expect(response.statusCode).toBe(200);
    const body = JSON.parse(response.body) as { x_opencode?: { unapplied?: string[] } };
    // `service_tier` used to be missing: the adapter accepted the field but never
    // recorded it, so `unapplied` claimed every knob had been applied.
    expect(body.x_opencode?.unapplied).toEqual(["temperature", "max_tokens", "service_tier"]);
  });

  it("lists service_tier on the streamed message_start and message_delta frames", async () => {
    const app = await makeApp();

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      temperature: 0.5,
      service_tier: "standard_only",
      stream: true,
      messages: [{ role: "user", content: "hi" }],
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSse(response.body).map((frame) => JSON.parse(frame.data) as StreamFrame);
    const start = frames.find((frame) => frame.type === "message_start");
    const delta = frames.find((frame) => frame.type === "message_delta");
    expect(start?.message?.x_opencode?.unapplied).toEqual(["temperature", "max_tokens", "service_tier"]);
    expect(delta?.x_opencode?.unapplied).toEqual(["temperature", "max_tokens", "service_tier"]);
  });
});

describe("A2 count_tokens charges a tool schema once", () => {
  it("bills only the bridge instructions plus the small per-tool overhead", async () => {
    const app = await makeApp();
    const messages = [{ role: "user", content: "hi" }];

    const definition: ToolDefinition = {
      name: "lookup",
      description: "Look something up in the index",
      parameters: {
        type: "object",
        properties: {
          query: { type: "string", description: "The query to run" },
          limit: { type: "integer", description: "Maximum number of hits" },
        },
        required: ["query"],
      },
    };
    const instructionsTokens = estimateTokens(createToolBridge([definition]).instructions);
    expect(instructionsTokens).toBeGreaterThan(0);

    const plain = await countTokens(app, { model: MODEL, messages });
    const withTools = await countTokens(app, {
      model: MODEL,
      messages,
      tools: [{ name: definition.name, description: definition.description, input_schema: definition.parameters }],
    });

    const delta = withTools - plain;
    // The bridge renders every tool, so its instructions already carry the whole
    // schema. The old bug charged instructions + the per-tool text + 4, roughly
    // doubling the real cost.
    expect(delta).toBeGreaterThanOrEqual(instructionsTokens);
    expect(delta).toBeLessThanOrEqual(instructionsTokens + 8);
  });
});

describe("A3 a data-URI image costs what the base64 spelling costs", () => {
  it("charges the same media tokens and reports a media method", async () => {
    const app = await makeApp();
    // 150 000 decoded bytes: 200 tokens at the documented 750 bytes/token.
    const encoded = Buffer.alloc(150_000, 7).toString("base64");

    const base64Response = await post(app, "/v1/messages/count_tokens", {
      model: MODEL,
      messages: [
        {
          role: "user",
          content: [
            { type: "text", text: "Describe this" },
            { type: "image", source: { type: "base64", media_type: "image/png", data: encoded } },
          ],
        },
      ],
    });
    const dataUriResponse = await post(app, "/v1/messages/count_tokens", {
      model: MODEL,
      messages: [
        {
          role: "user",
          content: [
            { type: "text", text: "Describe this" },
            { type: "image", source: { type: "url", url: `data:image/png;base64,${encoded}` } },
          ],
        },
      ],
    });

    expect(base64Response.statusCode).toBe(200);
    expect(dataUriResponse.statusCode).toBe(200);
    const base64Body = JSON.parse(base64Response.body) as { input_tokens: number; x_opencode: { method: string } };
    const dataUriBody = JSON.parse(dataUriResponse.body) as { input_tokens: number; x_opencode: { method: string } };

    // The URL spelling used to be counted as a 10-token placeholder because only
    // `source.data` was decoded; the data URI carries the same bytes.
    expect(dataUriBody.input_tokens).toBeGreaterThanOrEqual(base64Body.input_tokens - 20);
    expect(base64Body.input_tokens).toBeGreaterThanOrEqual(200);
    expect(dataUriBody.x_opencode.method).toContain("media");
    expect(base64Body.x_opencode.method).toContain("media");
  });
});

describe("A4 count_tokens charges output_config.format.json_schema", () => {
  it("adds well over 500 tokens for a 200-property schema", async () => {
    const app = await makeApp();
    const messages = [{ role: "user", content: "Emit the record." }];

    const properties: Record<string, { type: string; description: string }> = {};
    for (let index = 0; index < 200; index += 1) {
      properties[`field_${index}`] = {
        type: "string",
        description: `Description for field number ${index} that the model must respect when it fills the record.`,
      };
    }
    const schema = { type: "object", properties, required: Object.keys(properties) };

    const plain = await countTokens(app, { model: MODEL, messages });
    const withSchema = await countTokens(app, {
      model: MODEL,
      messages,
      output_config: { format: { type: "json_schema", schema } },
    });

    // The schema is rendered into the prompt by `buildPrompt`; the estimate used
    // to ignore it entirely and answer the identical count.
    expect(withSchema).toBeGreaterThan(plain + 500);
  });
});

describe("A5 /v1/messages bounds temperature and top_p", () => {
  it("rejects temperature: 5 and top_p: -1 with 400 invalid_request_error", async () => {
    const app = await makeApp();

    for (const payload of [
      { model: MODEL, max_tokens: 64, temperature: 5, messages: [{ role: "user", content: "hi" }] },
      { model: MODEL, max_tokens: 64, top_p: -1, messages: [{ role: "user", content: "hi" }] },
    ]) {
      const response = await post(app, "/v1/messages", payload);
      expect(response.statusCode, JSON.stringify(payload)).toBe(400);
      const error = JSON.parse(response.body) as AnthropicErrorBody;
      expect(error.type).toBe("error");
      expect(error.error.type).toBe("invalid_request_error");
    }
  });

  it("accepts temperature: 1 and top_p: 0", async () => {
    const app = await makeApp();

    const temperature = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      temperature: 1,
      messages: [{ role: "user", content: "hi" }],
    });
    expect(temperature.statusCode).toBe(200);

    const topP = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      top_p: 0,
      messages: [{ role: "user", content: "hi" }],
    });
    expect(topP.statusCode).toBe(200);
  });
});
