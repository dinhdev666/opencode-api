import { describe, expect, it } from "vitest";
import { buildServer } from "../src/server.js";
import { createTestContext } from "./helpers/context.js";

/** Drive the real app with a scripted context; the route never runs a completion. */
async function post(payload: Record<string, unknown>) {
  const ctx = createTestContext();
  const app = await buildServer(ctx);
  const response = await app.inject({
    method: "POST",
    url: "/v1/responses/input_tokens",
    headers: { authorization: "Bearer test-key" },
    payload,
  });
  await app.close();
  return response;
}

interface CountBody {
  object: string;
  input_tokens: number;
  x_opencode: { estimated: boolean; method: string };
}

describe("POST /v1/responses/input_tokens", () => {
  it("estimates the input tokens of a string input", async () => {
    const response = await post({ model: "big-pickle", input: "Hello world, this is a prompt." });

    expect(response.statusCode).toBe(200);
    const body = response.json() as CountBody;
    expect(body.object).toBe("response.input_tokens");
    expect(body.input_tokens).toBeGreaterThan(0);
    // The value is documented as an estimate, exactly like `count_tokens`.
    expect(body.x_opencode).toEqual({ estimated: true, method: "mixed" });
  });

  it("grows with the input and counts every text-bearing item", async () => {
    const short = (await post({ model: "big-pickle", input: "one two" })).json() as CountBody;
    const long = (
      await post({
        model: "big-pickle",
        instructions: "Answer in one sentence.",
        input: [
          { role: "user", content: [{ type: "input_text", text: "What is the weather in Hanoi today?" }] },
          { type: "function_call", call_id: "call_1", name: "get_weather", arguments: '{"city":"Hanoi"}' },
          { type: "function_call_output", call_id: "call_1", output: "31 degrees and humid" },
        ],
      })
    ).json() as CountBody;

    expect(long.input_tokens).toBeGreaterThan(short.input_tokens);

    // A tool declaration costs prompt text too, so declaring it must not lower the
    // estimate.
    const withTool = (
      await post({
        model: "big-pickle",
        input: "What is the weather in Hanoi today?",
        tools: [{ type: "function", name: "get_weather", description: "weather", parameters: { type: "object" } }],
      })
    ).json() as CountBody;
    const withoutTool = (
      await post({ model: "big-pickle", input: "What is the weather in Hanoi today?" })
    ).json() as CountBody;
    expect(withTool.input_tokens).toBeGreaterThan(withoutTool.input_tokens);
  });

  it("counts CJK input as roughly one token per character", async () => {
    const latin = (await post({ model: "big-pickle", input: "abcd" })).json() as CountBody;
    const cjk = (await post({ model: "big-pickle", input: "日本語のプロンプト" })).json() as CountBody;
    // Four Latin characters are one token; eight CJK characters are eight.
    expect(latin.input_tokens).toBeLessThan(cjk.input_tokens);
  });

  it("rejects a request without a model and an unknown model", async () => {
    const bad = await post({ input: "hello" });
    expect(bad.statusCode).toBe(400);
    expect((bad.json() as { error: { code: string } }).error.code).toBe("invalid_request");

    const missing = await post({ model: "does-not-exist", input: "hello" });
    expect(missing.statusCode).toBe(404);
    expect((missing.json() as { error: { code: string } }).error.code).toBe("model_not_found");
  });

  it("rejects a body without input instead of estimating one token", async () => {
    // `input` used to be optional and the estimate was floored at `1`, so a client
    // that mis-serialised the field got a plausible-looking number back. The real
    // endpoint requires `input`, and `/v1/responses` here rejects a missing one.
    for (const payload of [{ model: "big-pickle" }, { model: "big-pickle", input: "" }, { model: "big-pickle", input: [] }]) {
      const response = await post(payload);
      expect(response.statusCode, JSON.stringify(payload)).toBe(400);
      const body = response.json() as { error: { code: string; param?: string } };
      expect(body.error.code).toBe("invalid_request");
      expect(body.error.param).toBe("input");
    }
  });

  it("requires a credential like every other /v1 route", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses/input_tokens",
      payload: { model: "big-pickle", input: "hello" },
    });
    await app.close();
    expect(response.statusCode).toBe(401);
  });
});
