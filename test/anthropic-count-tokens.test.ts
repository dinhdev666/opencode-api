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
import { buildServer } from "../src/server.js";
import type { ToolDefinition } from "../src/types/internal.js";
import { createTestContext } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "deepseek-v4.1-flash-free";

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

  it("does not charge the bridge when tool_choice disables tool use", async () => {
    const app = await server();
    const messages = [{ role: "user", content: "hi" }];
    const tools = [{ name: "noop", description: "Do nothing", input_schema: { type: "object", properties: {} } }];

    const auto = await estimateInputTokens(app, { model: MODEL, messages, tools });
    const disabled = await estimateInputTokens(app, {
      model: MODEL,
      messages,
      tools,
      tool_choice: { type: "none" },
    });

    expect(disabled).toBeLessThan(auto);
    expect(createToolBridge([{ name: "noop", description: "Do nothing", parameters: { type: "object" } }], "none").instructions).toBe("");
  });
});
