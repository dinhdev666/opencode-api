/**
 * Live integration tests.
 *
 * These call a **running** opencode-api instance, which in turn talks to a real
 * OpenCode CLI installation. They are skipped unless both environment variables
 * below are set, so `pnpm test` never needs network, credentials or the CLI.
 *
 *   OPENCODE_API_URL=http://127.0.0.1:20123
 *   OPENCODE_API_KEY=<one of OPENCODE_API_KEYS>
 *
 * Run with `pnpm test:integration`.
 *
 * The OpenCode free tier applies per-model quotas; a 429 is reported by skipping
 * the affected test (with a message) rather than failing the run.
 */
import { describe, expect, it } from "vitest";

const BASE_URL = (process.env["OPENCODE_API_URL"] ?? "").replace(/\/+$/, "");
const API_KEY = process.env["OPENCODE_API_KEY"] ?? "";
const MODEL = process.env["OPENCODE_INTEGRATION_MODEL"] ?? "opencode/deepseek-v4.1-flash-free";

const enabled = BASE_URL !== "" && API_KEY !== "";

const AUTH: Record<string, string> = {
  authorization: `Bearer ${API_KEY}`,
  "content-type": "application/json",
};

interface JsonResponse {
  status: number;
  body: unknown;
  text: string;
}

async function postJson(path: string, payload: unknown, headers: Record<string, string> = {}): Promise<JsonResponse> {
  const response = await fetch(BASE_URL + path, {
    method: "POST",
    headers: { ...AUTH, ...headers },
    body: JSON.stringify(payload),
  });
  const text = await response.text();
  let body: unknown = text;
  try {
    body = JSON.parse(text);
  } catch {
    /* keep the raw text */
  }
  return { status: response.status, body, text };
}

/** Mirrors the small SSE parser used by the smoke script. */
async function postStream(
  path: string,
  payload: unknown,
  headers: Record<string, string> = {},
): Promise<{ status: number; frames: Array<{ event?: string; data: string }> }> {
  const response = await fetch(BASE_URL + path, {
    method: "POST",
    headers: { ...AUTH, accept: "text/event-stream", ...headers },
    body: JSON.stringify(payload),
  });
  if (!response.ok || !response.body) return { status: response.status, frames: [] };

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  const frames: Array<{ event?: string; data: string }> = [];
  let buffer = "";

  for (;;) {
    const chunk = await reader.read();
    if (chunk.done) break;
    buffer += decoder.decode(chunk.value, { stream: true });
    let boundary = buffer.indexOf("\n\n");
    while (boundary !== -1) {
      const block = buffer.slice(0, boundary);
      buffer = buffer.slice(boundary + 2);
      if (!block.startsWith(":")) {
        let event: string | undefined;
        const dataLines: string[] = [];
        for (const line of block.split("\n")) {
          if (line.startsWith("event:")) event = line.slice(6).trim();
          else if (line.startsWith("data:")) dataLines.push(line.slice(5).replace(/^ /, ""));
        }
        if (dataLines.length > 0) {
          const frame: { event?: string; data: string } = { data: dataLines.join("\n") };
          if (event !== undefined) frame.event = event;
          frames.push(frame);
        }
      }
      boundary = buffer.indexOf("\n\n");
    }
  }

  return { status: response.status, frames };
}

/** True when the upstream quota blocked the call. */
function isQuota(status: number, body: unknown): boolean {
  return status === 429 || (typeof body === "object" && body !== null && String((body as { code?: string }).code).includes("free-limit"));
}

/**
 * True when a streaming response reported an upstream quota failure.
 *
 * Streaming requests already have a 200 status by the time the provider answers,
 * so a quota error can only be reported as an in-stream error frame.
 */
function streamHitQuota(frames: Array<{ event?: string; data: string }>): boolean {
  return frames.some((frame) => {
    if (frame.event !== "error" && !frame.data.includes('"error"')) return false;
    return frame.data.includes("free-limit") || frame.data.includes("rate_limit") || frame.data.includes("Free usage limit");
  });
}

describe.skipIf(!enabled)("live gateway", () => {
  it("answers the health and readiness probes", async () => {
    const health = await fetch(`${BASE_URL}/health`);
    expect(health.status).toBe(200);
    const ready = await fetch(`${BASE_URL}/ready`, { headers: { authorization: `Bearer ${API_KEY}` } });
    expect([200, 503]).toContain(ready.status);
  });

  it("requires an API key", async () => {
    const response = await fetch(`${BASE_URL}/v1/models`);
    expect(response.status).toBe(401);
  });

  it("lists models with capabilities and reasoning efforts", async () => {
    const response = await fetch(`${BASE_URL}/v1/models`, { headers: AUTH });
    expect(response.status).toBe(200);
    const body = (await response.json()) as { data: Array<Record<string, unknown>> };
    expect(body.data.length).toBeGreaterThan(0);
    const first = body.data[0] as Record<string, unknown>;
    expect(typeof first["id"]).toBe("string");
    expect(typeof first["object"]).toBe("string");
    expect(typeof (first["capabilities"] as Record<string, unknown>)["input"]).toBe("object");
    expect(typeof (first["reasoning"] as Record<string, unknown>)["supported"]).toBe("boolean");
    // Verified upstream fact: `time.released` arrives in milliseconds and must be
    // reported in seconds.
    expect(first["created"] as number).toBeLessThan(1e11);
  });

  it("completes a chat request", async (context) => {
    const response = await postJson("/v1/chat/completions", {
      model: MODEL,
      messages: [{ role: "user", content: "Reply with exactly: INTEGRATION-OK" }],
      max_tokens: 64,
    });
    if (isQuota(response.status, response.body)) context.skip("OpenCode free-tier quota exhausted");
    expect(response.status).toBe(200);
    const body = response.body as { object: string; choices: Array<{ message: { content: string } }>; usage: { prompt_tokens: number } };
    expect(body.object).toBe("chat.completion");
    expect(typeof body.choices[0]?.message.content).toBe("string");
    expect(typeof body.usage.prompt_tokens).toBe("number");
  });

  it("streams a chat response", async (context) => {
    const response = await postStream("/v1/chat/completions", {
      model: MODEL,
      messages: [{ role: "user", content: "Count from 1 to 3." }],
      stream: true,
    });
    if (response.status === 429 || streamHitQuota(response.frames)) context.skip("OpenCode free-tier quota exhausted");
    expect(response.status).toBe(200);
    expect(response.frames.at(-1)?.data).toBe("[DONE]");
    const text = response.frames
      .filter((frame) => frame.data !== "[DONE]")
      .map((frame) => (JSON.parse(frame.data) as { choices?: Array<{ delta?: { content?: string } }> }).choices?.[0]?.delta?.content ?? "")
      .join("");
    expect(text.length).toBeGreaterThan(0);
  });

  it("completes an Anthropic messages request", async (context) => {
    const response = await postJson(
      "/v1/messages",
      { model: MODEL, max_tokens: 64, messages: [{ role: "user", content: "Reply with exactly: ANTHROPIC-OK" }] },
      { "anthropic-version": "2023-06-01" },
    );
    if (isQuota(response.status, response.body)) context.skip("OpenCode free-tier quota exhausted");
    expect(response.status).toBe(200);
    const body = response.body as { type: string; content: unknown[]; usage: { input_tokens: number } };
    expect(body.type).toBe("message");
    expect(Array.isArray(body.content)).toBe(true);
    expect(typeof body.usage.input_tokens).toBe("number");
  });

  it("streams an Anthropic messages response", async (context) => {
    const response = await postStream(
      "/v1/messages",
      { model: MODEL, max_tokens: 64, stream: true, messages: [{ role: "user", content: "Count to three." }] },
      { "anthropic-version": "2023-06-01" },
    );
    if (response.status === 429 || streamHitQuota(response.frames)) context.skip("OpenCode free-tier quota exhausted");
    expect(response.status).toBe(200);
    const names = response.frames.map((frame) => frame.event);
    expect(names[0]).toBe("message_start");
    expect(names.at(-1)).toBe("message_stop");
  });

  it("completes an OpenAI responses request", async (context) => {
    const response = await postJson("/v1/responses", { model: MODEL, input: "Reply with exactly: RESPONSES-OK" });
    if (isQuota(response.status, response.body)) context.skip("OpenCode free-tier quota exhausted");
    expect(response.status).toBe(200);
    const body = response.body as { object: string; output_text: string; usage: { input_tokens: number } };
    expect(body.object).toBe("response");
    expect(typeof body.output_text).toBe("string");
    expect(typeof body.usage.input_tokens).toBe("number");
  });

  it("estimates tokens for count_tokens", async () => {
    const response = await postJson(
      "/v1/messages/count_tokens",
      { model: MODEL, messages: [{ role: "user", content: "Hello world from the integration test." }] },
      { "anthropic-version": "2023-06-01" },
    );
    expect(response.status).toBe(200);
    expect((response.body as { input_tokens: number }).input_tokens).toBeGreaterThan(0);
  });

  it("reports embeddings as unsupported and unknown models as 404", async () => {
    const embeddings = await postJson("/v1/embeddings", { model: MODEL, input: "hello" });
    expect(embeddings.status).toBe(501);

    const unknown = await postJson("/v1/chat/completions", {
      model: "opencode/definitely-not-a-model",
      messages: [{ role: "user", content: "hi" }],
    });
    expect(unknown.status).toBe(404);
  });
});

// Without `OPENCODE_API_URL`/`OPENCODE_API_KEY` the whole file is skipped.
// `pnpm test:all` refuses to start in that case instead of reporting a green
// suite, so this file deliberately reports skipped rather than passing a test
// that asserts nothing.
describe.skipIf(enabled)("live gateway", () => {
  it.skip("needs OPENCODE_API_URL and OPENCODE_API_KEY", () => undefined);
});
