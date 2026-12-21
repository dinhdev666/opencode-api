/**
 * Unit tests for the OpenAI-compatible legacy completions surface.
 */
import { describe, expect, it } from "vitest";
import type { FastifyInstance } from "fastify";
import { ApiError } from "../src/errors.js";
import { buildServer } from "../src/server.js";
import { EMPTY_USAGE, type CompletionEvent, type InternalRequest } from "../src/types/internal.js";
import { createTestContext, parseSse, parseSseJson } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/deepseek-v4.1-flash-free";

/** Build the real gateway; `buildServer` registers the completions surface. */
async function buildCompletionServer(ctx: ReturnType<typeof createTestContext>): Promise<FastifyInstance> {
  return buildServer(ctx);
}

interface CompletionChoice {
  text: string;
  index: number;
  logprobs: null;
  finish_reason: string | null;
}

interface CompletionBody {
  id: string;
  object: string;
  created: number;
  model: string;
  choices: CompletionChoice[];
  usage: Record<string, unknown>;
  x_opencode: Record<string, unknown>;
}

/** A streamed `text_completion` chunk, including the terminal-frame extension. */
interface StreamChunk {
  choices: CompletionChoice[];
  usage?: Record<string, unknown> | null;
  x_opencode?: Record<string, unknown>;
}

/** Terminal error frame: the OpenAI `error` object plus the gateway extension. */
interface ErrorFrame {
  error?: { message: string; type: string; code: string; param: string | null };
  x_opencode?: Record<string, unknown>;
  choices?: unknown;
  usage?: unknown;
}

function textScript(request: InternalRequest): CompletionEvent[] {
  return [
    {
      kind: "start",
      sessionId: "ses_cmpl",
      messageId: "msg_cmpl",
      model: request.model,
      agent: "build",
      reusedSession: false,
      reasoningEnabled: false,
    },
    { kind: "text_delta", text: "Hello", ordinal: 0 },
    { kind: "text_delta", text: " world", ordinal: 0 },
    { kind: "end", finishReason: "stop", usage: { ...EMPTY_USAGE, inputTokens: 12, outputTokens: 4, totalTokens: 16 }, messageId: "msg_cmpl" },
  ];
}

describe("POST /v1/completions (non-streaming)", () => {
  it("returns an OpenAI text_completion object and maps the prompt to one user message", async () => {
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ script: textScript, onRun: (request) => captured.push(request) });
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", stop: "END", temperature: 0.2, max_tokens: 32, user: "u-1" },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as CompletionBody;
    expect(body.id).toMatch(/^cmpl-/);
    expect(body.object).toBe("text_completion");
    expect(body.model).toBe(MODEL);
    expect(body.created).toBeGreaterThan(0);
    expect(body.choices).toEqual([
      { text: "Hello world", index: 0, logprobs: null, finish_reason: "stop" },
    ]);
    expect(body.usage).toEqual({
      prompt_tokens: 12,
      completion_tokens: 4,
      total_tokens: 16,
      completion_tokens_details: { reasoning_tokens: 0 },
      prompt_tokens_details: { cached_tokens: 0 },
    });
    expect(body.x_opencode).toMatchObject({
      session_id: "ses_cmpl",
      agent: "build",
      variant: null,
      reused_session: false,
      reasoning: { enabled: false, note: null },
      native_tool_calls: [],
      unapplied: ["temperature", "max_tokens"],
    });

    expect(captured[0]?.surface).toBe("openai.completions");
    expect(captured[0]?.messages).toEqual([{ role: "user", text: "Say hello" }]);
    // Accepted and recorded; `x_opencode.unapplied` says they were not applied.
    expect(captured[0]?.maxTokens).toBe(32);
    expect(captured[0]?.temperature).toBe(0.2);
    expect(captured[0]?.stop).toEqual(["END"]);
    expect(captured[0]?.stream).toBe(false);

    await app.close();
  });

  it("omits x_opencode.unapplied when no generation knob was supplied", async () => {
    const ctx = createTestContext({ script: textScript });
    const app = await buildCompletionServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello" },
    });

    expect(response.statusCode).toBe(200);
    expect((response.json() as CompletionBody).x_opencode["unapplied"]).toBeUndefined();
    await app.close();
  });

  it("accepts top_p and service_tier, records them and names them in x_opencode.unapplied", async () => {
    // P9: this was the only surface that silently dropped `top_p` (no schema
    // entry, so zod stripped it), and `service_tier` was accepted without any
    // diagnostic. Both are now recorded and listed like the chat surface does.
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ script: textScript, onRun: (request) => captured.push(request) });
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", top_p: 0.9, temperature: 0.2, service_tier: "flex" },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as CompletionBody;
    expect(captured[0]?.topP).toBe(0.9);
    expect(captured[0]?.temperature).toBe(0.2);
    expect(captured[0]?.serviceTier).toBe("flex");
    expect(body.x_opencode["unapplied"]).toEqual(["temperature", "top_p", "service_tier"]);
    await app.close();
  });

  it("reports x_opencode.cost on the buffered body (P-22)", async () => {
    // The orchestrator accumulates `session.step.ended.cost` and puts the total
    // on the collected result; the scripted collector in
    // `test/helpers/context.ts` does not aggregate it, so the field is attached
    // here to exercise the adapter in isolation.
    const ctx = createTestContext({ script: textScript });
    const collect = ctx.completion.collect;
    ctx.completion.collect = async (request, deps, options) =>
      Object.assign(await collect(request, deps, options), { cost: 0.25 });
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello" },
    });

    expect(response.statusCode).toBe(200);
    expect((response.json() as CompletionBody).x_opencode["cost"]).toBe(0.25);

    const plainCtx = createTestContext({ script: textScript });
    const plainApp = await buildCompletionServer(plainCtx);
    const plain = await plainApp.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello" },
    });
    expect((plain.json() as CompletionBody).x_opencode["cost"]).toBeUndefined();

    await app.close();
    await plainApp.close();
  });

  it("rejects every field that changes the response shape with 400 unsupported_parameter", async () => {
    const ctx = createTestContext({ script: textScript });
    const app = await buildCompletionServer(ctx);
    const rejections: Array<{ field: string; payload: Record<string, unknown>; param: string }> = [
      { field: "logprobs", payload: { logprobs: 2 }, param: "logprobs" },
      { field: "top_logprobs", payload: { top_logprobs: 2 }, param: "top_logprobs" },
      { field: "best_of", payload: { best_of: 2 }, param: "best_of" },
      { field: "suffix", payload: { suffix: "end" }, param: "suffix" },
      { field: "modalities", payload: { modalities: ["text", "audio"] }, param: "modalities" },
      { field: "store", payload: { store: true }, param: "store" },
      { field: "functions", payload: { functions: [{ name: "lookup" }] }, param: "functions" },
    ];

    for (const { field, payload, param } of rejections) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/completions",
        headers: AUTH,
        payload: { model: MODEL, prompt: "hi", ...payload },
      });
      expect(response.statusCode, `${field} must be rejected`).toBe(400);
      const body = response.json() as { error: { code: string; param: string | null } };
      expect(body.error.code, `${field} must be unsupported_parameter`).toBe("unsupported_parameter");
      expect(body.error.param, `${field} must name itself`).toBe(param);
    }

    // `logprobs: false` and `logprobs: 0` request nothing and are accepted.
    for (const logprobs of [false, 0]) {
      const accepted = await app.inject({
        method: "POST",
        url: "/v1/completions",
        headers: AUTH,
        payload: { model: MODEL, prompt: "hi", logprobs },
      });
      expect(accepted.statusCode).toBe(200);
    }

    await app.close();
  });

  it("truncates the visible completion at the first stop delimiter on both paths", async () => {
    const ctx = createTestContext({ script: textScript });
    const app = await buildCompletionServer(ctx);
    const payload = { model: MODEL, prompt: "Say hello", stop: [" world"] };

    const buffered = await app.inject({ method: "POST", url: "/v1/completions", headers: AUTH, payload });
    expect(buffered.statusCode).toBe(200);
    expect((buffered.json() as CompletionBody).choices[0]?.text).toBe("Hello");

    const streamed = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { ...payload, stream: true },
    });
    expect(streamed.statusCode).toBe(200);
    const chunks = parseSseJson<{ choices: CompletionChoice[] }>(streamed.body).map((frame) => frame.json);
    const text = chunks.map((chunk) => chunk.choices[0]?.text ?? "").join("");
    expect(text).toBe("Hello");

    await app.close();
  });

  it("forwards x-conversation-id and x-opencode-agent", async () => {
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ onRun: (request) => captured.push(request) });

    const app = await buildCompletionServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: { ...AUTH, "x-conversation-id": "conv-42", "x-opencode-agent": "plan" },
      payload: { model: MODEL, prompt: "Continue this thought" },
    });
    expect(response.statusCode).toBe(200);
    // The correlation header and the agent override work exactly as on the chat
    // surface.
    expect(captured[0]?.conversationKey).toBe("conv-42");
    expect(captured[0]?.agent).toBe("plan");
    await app.close();
  });

  it("accepts a one-element array prompt with the default n and never merges prompts", async () => {
    // P6. A one-element array is the spec-valid way to name a single prompt, so
    // it is accepted with the default `n`; the single element is unwrapped, not
    // joined, so `index: 0` keeps mapping to that prompt.
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ onRun: (request) => captured.push(request) });

    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: ["first"] },
    });

    expect(response.statusCode).toBe(200);
    expect(captured[0]?.messages).toEqual([{ role: "user", text: "first" }]);
    await app.close();
  });

  it("rejects n != 1 with 400", async () => {
    const ctx = createTestContext();
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "hi", n: 2 },
    });

    expect(response.statusCode).toBe(400);
    expect((response.json() as { error: { param: string } }).error.param).toBe("n");
    await app.close();
  });

  it("rejects an array prompt with more than one element", async () => {
    const ctx = createTestContext();
    const app = await buildCompletionServer(ctx);

    // Omitted `n` means the default of 1: the array itself is the problem, not
    // the missing `n`, and the field named is `prompt`.
    const missingN = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: ["a", "b"] },
    });
    expect(missingN.statusCode).toBe(400);
    const missingNError = (missingN.json() as { error: { code: string; param: string } }).error;
    expect(missingNError.param).toBe("prompt");
    expect(missingNError.code).toBe("unsupported_parameter");

    // Explicit `n: 1` does not make a multi-element array legal.
    const explicitN = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: ["a", "b"], n: 1 },
    });
    expect(explicitN.statusCode).toBe(400);
    expect((explicitN.json() as { error: { code: string; param: string } }).error.code).toBe(
      "unsupported_parameter",
    );

    const nIsTwo = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: ["a", "b"], n: 2 },
    });
    expect(nIsTwo.statusCode).toBe(400);
    expect((nIsTwo.json() as { error: { param: string } }).error.param).toBe("n");
    await app.close();
  });

  it("rejects echo: true with 400 unsupported_parameter", async () => {
    const ctx = createTestContext();
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "hi", echo: true },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as { error: { code: string; param: string } };
    expect(body.error.code).toBe("unsupported_parameter");
    expect(body.error.param).toBe("echo");
    await app.close();
  });

  it("rejects an unknown model with 404 before streaming", async () => {
    const ctx = createTestContext();
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: "opencode/nope", prompt: "hi", stream: true },
    });

    expect(response.statusCode).toBe(404);
    expect(response.headers["content-type"]).toContain("application/json");
    expect((response.json() as { error: { code: string } }).error.code).toBe("model_not_found");
    await app.close();
  });

  it("rejects a missing prompt and a missing model with 400", async () => {
    const ctx = createTestContext();
    const app = await buildCompletionServer(ctx);

    const missingPrompt = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL },
    });
    expect(missingPrompt.statusCode).toBe(400);

    const missingModel = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { prompt: "hi" },
    });
    expect(missingModel.statusCode).toBe(400);
    await app.close();
  });

  it("rejects an empty prompt instead of billing the `Continue.` fallback", async () => {
    let ran = false;
    const ctx = createTestContext({
      onRun: () => {
        ran = true;
      },
    });
    const app = await buildCompletionServer(ctx);

    for (const prompt of ["", "   ", [""], []]) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/completions",
        headers: AUTH,
        payload: { model: MODEL, prompt },
      });
      expect(response.statusCode, `${JSON.stringify(prompt)} must be rejected`).toBe(400);
      const body = response.json() as { error: { code: string; param: string } };
      expect(body.error.code).toBe("invalid_request");
      expect(body.error.param).toBe("prompt");
    }

    expect(ran).toBe(false);
    await app.close();
  });

  it("reports an errored turn as 502 upstream_error instead of a completed 200", async () => {
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        ...textScript(request).slice(0, -1),
        {
          kind: "end",
          finishReason: "error",
          usage: { ...EMPTY_USAGE, inputTokens: 12, outputTokens: 4, totalTokens: 16 },
          messageId: "msg_cmpl",
        },
      ],
    });
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello" },
    });

    // Same cause, same code as /v1/responses (`status: "failed"` +
    // `code: "upstream_error"`): an upstream failure must never look like a
    // completed turn with `finish_reason: "stop"`.
    expect(response.statusCode).toBe(502);
    const body = response.json() as { error: { message: string; type: string; code: string } };
    expect(body.error.code).toBe("upstream_error");
    expect(body.error.type).toBe("api_error");
    expect(body.error.message).toBe("The upstream completion ended with an error.");

    await app.close();
  });
});

describe("pure request validation (I-01)", () => {
  it("rejects an empty prompt and an oversized stop list before resolving the model", async () => {
    const ran: InternalRequest[] = [];
    const ctx = createTestContext({ script: textScript, onRun: (request) => ran.push(request) });
    const app = await buildCompletionServer(ctx);

    const cases: Array<{ payload: Record<string, unknown>; param: string }> = [
      { payload: { prompt: "   " }, param: "prompt" },
      { payload: { prompt: [""] }, param: "prompt" },
      { payload: { prompt: "hi", stop: Array.from({ length: 17 }, (_, index) => `s${index}`) }, param: "stop" },
      { payload: { prompt: "hi", stop: "x".repeat(300) }, param: "stop" },
    ];

    for (const entry of cases) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/completions",
        headers: AUTH,
        // The model does not exist: a 404 would prove resolution ran first.
        payload: { model: "opencode/does-not-exist", ...entry.payload },
      });
      expect(response.statusCode, JSON.stringify(entry.payload)).toBe(400);
      const error = (response.json() as { error: { code: string; param: string | null } }).error;
      expect(error.code, JSON.stringify(entry.payload)).toBe("invalid_request");
      expect(error.param, JSON.stringify(entry.payload)).toBe(entry.param);
    }

    expect(ran).toHaveLength(0);
    await app.close();
  });
});

describe("POST /v1/completions (streaming)", () => {
  it("emits text_completion chunks in order and terminates with [DONE]", async () => {
    const ctx = createTestContext({ script: textScript });
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", stream: true },
    });

    expect(response.statusCode).toBe(200);
    expect(response.headers["content-type"]).toContain("text/event-stream");

    const frames = parseSse(response.body);
    expect(frames.at(-1)?.data).toBe("[DONE]");

    const chunks = parseSseJson<{ id: string; object: string; created: number; model: string; choices: CompletionChoice[] }>(
      response.body,
    ).map((frame) => frame.json);
    expect(chunks.length).toBeGreaterThanOrEqual(3);
    expect(new Set(chunks.map((chunk) => chunk.id)).size).toBe(1);
    expect(chunks.every((chunk) => chunk.object === "text_completion")).toBe(true);
    expect(chunks.every((chunk) => chunk.model === MODEL)).toBe(true);
    expect(chunks.map((chunk) => chunk.choices[0]?.text)).toEqual(["Hello", " world", ""]);
    expect(chunks[0]?.choices[0]?.logprobs).toBeNull();
    expect(chunks[0]?.choices[0]?.index).toBe(0);
    expect(chunks[0]?.choices[0]?.finish_reason).toBeNull();
    expect(chunks.at(-1)?.choices[0]?.finish_reason).toBe("stop");

    await app.close();
  });

  it("appends a usage chunk before [DONE] when include_usage is set", async () => {
    const ctx = createTestContext({ script: textScript });
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", stream: true, stream_options: { include_usage: true } },
    });

    const chunks = parseSseJson<{ choices: CompletionChoice[]; usage?: Record<string, unknown> }>(response.body).map(
      (frame) => frame.json,
    );
    const usageChunk = chunks.at(-1);
    expect(usageChunk?.choices).toEqual([]);
    expect(usageChunk?.usage).toEqual({
      prompt_tokens: 12,
      completion_tokens: 4,
      total_tokens: 16,
      completion_tokens_details: { reasoning_tokens: 0 },
      prompt_tokens_details: { cached_tokens: 0 },
    });
    expect(parseSse(response.body).at(-1)?.data).toBe("[DONE]");
    // With `include_usage`, every chunk before the terminal usage chunk carries
    // `usage: null` so a client can read the field unconditionally.
    for (const chunk of chunks.slice(0, -1)) {
      expect(chunk.usage).toBeNull();
    }

    await app.close();
  });

  it("reports a pre-stream failure with a real HTTP status", async () => {
    const ctx = createTestContext({
      script: () => {
        throw new Error("upstream exploded");
      },
    });
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "hi", stream: true },
    });

    expect(response.statusCode).toBe(500);
    expect((response.json() as { error: { type: string } }).error.type).toBe("api_error");
    await app.close();
  });

  it("reports an error frame when the stream fails after the first chunk", async () => {
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        ...textScript(request).slice(0, -1),
        { kind: "error", error: ApiError.unavailable("late failure") },
      ],
    });
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "hi", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSseJson<{ error?: { message: string } }>(response.body);
    expect(frames.at(-1)?.json.error?.message).toBe("late failure");
    await app.close();
  });

  it("ends an errored turn with an error frame and no finish chunk or [DONE]", async () => {
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        ...textScript(request).slice(0, -1),
        {
          kind: "end",
          finishReason: "error",
          usage: { ...EMPTY_USAGE, inputTokens: 12, outputTokens: 4, totalTokens: 16 },
          messageId: "msg_cmpl",
        },
      ],
    });
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSseJson<{ error?: { code: string }; choices?: CompletionChoice[] }>(response.body);
    // Two text chunks, then the terminal error frame.
    expect(frames).toHaveLength(3);
    expect(frames.at(-1)?.json.error?.code).toBe("upstream_error");
    expect(frames.some((frame) => frame.json.choices?.[0]?.finish_reason === "stop")).toBe(false);
    expect(parseSse(response.body).some((frame) => frame.data === "[DONE]")).toBe(false);

    await app.close();
  });

  it("flushes stop-filter-held text through a content chunk before a mid-stream error frame", async () => {
    // B-11: `stop: " world"` makes the filter hold the trailing " wor" (a prefix
    // of the delimiter), so only "Hello" reaches the wire through the deltas.
    // The held tail must be flushed before the terminal error frame.
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        ...textScript(request).slice(0, -2),
        { kind: "text_delta", text: " wor", ordinal: 0 },
        { kind: "error", error: ApiError.unavailable("late failure") },
      ],
    });
    const app = await buildCompletionServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", stream: true, stop: " world" },
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSseJson<StreamChunk & ErrorFrame>(response.body);
    const contentFrames = frames.filter((frame) => frame.json.error === undefined);
    const text = contentFrames.map((frame) => frame.json.choices[0]?.text ?? "").join("");
    expect(text).toBe("Hello wor");
    expect(contentFrames.map((frame) => frame.json.choices[0]?.text)).toEqual(["Hello", " wor"]);
    expect(contentFrames.every((frame) => frame.json.choices[0]?.finish_reason === null)).toBe(true);
    expect(frames.at(-1)?.json.error?.message).toBe("late failure");
    expect(frames.at(-1)?.json.choices).toBeUndefined();
    expect(parseSse(response.body).some((frame) => frame.data === "[DONE]")).toBe(false);
    await app.close();
  });

  it("still suppresses a completed stop delimiter when the stream then fails", async () => {
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        ...textScript(request).slice(0, -1),
        { kind: "error", error: ApiError.unavailable("late failure") },
      ],
    });
    const app = await buildCompletionServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", stream: true, stop: ["lo world"] },
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSseJson<StreamChunk & ErrorFrame>(response.body);
    const text = frames
      .filter((frame) => frame.json.error === undefined)
      .map((frame) => frame.json.choices[0]?.text ?? "")
      .join("");
    expect(text).toBe("Hel");
    expect(frames.at(-1)?.json.error?.message).toBe("late failure");
    await app.close();
  });

  it("carries usage and cost in x_opencode on a mid-stream error frame without changing the OpenAI error object", async () => {
    const failureUsage = { ...EMPTY_USAGE, inputTokens: 10, outputTokens: 3, totalTokens: 13 };
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        ...textScript(request).slice(0, -1),
        { kind: "usage", usage: failureUsage },
        { kind: "error", error: ApiError.unavailable("late failure"), usage: failureUsage, cost: 0.125 },
      ],
    });
    const app = await buildCompletionServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSseJson<StreamChunk & ErrorFrame>(response.body);
    const last = frames.at(-1)?.json;
    expect(last?.error).toEqual({
      message: "late failure",
      type: "api_error",
      code: "overloaded_error",
      param: null,
    });
    expect(last?.x_opencode).toEqual({
      usage: {
        prompt_tokens: 10,
        completion_tokens: 3,
        total_tokens: 13,
        completion_tokens_details: { reasoning_tokens: 0 },
        prompt_tokens_details: { cached_tokens: 0 },
      },
      cost: 0.125,
    });
    expect(last?.usage).toBeUndefined();
    expect(last?.choices).toBeUndefined();
    expect(parseSse(response.body).some((frame) => frame.data === "[DONE]")).toBe(false);
    await app.close();
  });

  it("carries usage and cost on the error frame of an errored turn", async () => {
    const failureUsage = { ...EMPTY_USAGE, inputTokens: 12, outputTokens: 4, totalTokens: 16 };
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        ...textScript(request).slice(0, -1),
        { kind: "end", finishReason: "error", usage: failureUsage, messageId: "msg_cmpl", cost: 0.25 },
      ],
    });
    const app = await buildCompletionServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const last = parseSseJson<StreamChunk & ErrorFrame>(response.body).at(-1)?.json;
    expect(last?.error?.code).toBe("upstream_error");
    expect(last?.x_opencode).toEqual({
      usage: {
        prompt_tokens: 12,
        completion_tokens: 4,
        total_tokens: 16,
        completion_tokens_details: { reasoning_tokens: 0 },
        prompt_tokens_details: { cached_tokens: 0 },
      },
      cost: 0.25,
    });
    await app.close();
  });

  it("keeps the bare error frame when a failure reports no usage or cost", async () => {
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        ...textScript(request).slice(0, -1),
        { kind: "error", error: ApiError.unavailable("late failure") },
      ],
    });
    const app = await buildCompletionServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const last = parseSseJson<StreamChunk & ErrorFrame>(response.body).at(-1)?.json;
    expect(last?.error?.message).toBe("late failure");
    expect(last?.x_opencode).toBeUndefined();
    expect(Object.keys(last ?? {})).toEqual(["error"]);
    await app.close();
  });

  it("reports x_opencode.unapplied on the streamed finish chunk", async () => {
    // P-16: `docs/API.md` promises `unapplied` on every response, but the
    // streamed finish chunk carried no `x_opencode` while the buffered body did.
    const ctx = createTestContext({ script: textScript });
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", temperature: 0.2, stream: true },
    });

    expect(response.statusCode).toBe(200);
    const chunks = parseSseJson<StreamChunk>(response.body).map((frame) => frame.json);
    const finish = chunks.find((chunk) => chunk.choices[0]?.finish_reason === "stop");
    expect(finish?.x_opencode).toEqual({ unapplied: ["temperature"] });
    // Only the terminal chunk carries the extension.
    expect(chunks[0]?.x_opencode).toBeUndefined();

    await app.close();
  });

  it("reports x_opencode.cost on the streamed finish chunk (P-22)", async () => {
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        ...textScript(request).slice(0, -1),
        {
          kind: "end",
          finishReason: "stop",
          usage: { ...EMPTY_USAGE, inputTokens: 12, outputTokens: 4, totalTokens: 16 },
          messageId: "msg_cmpl",
          cost: 0.25,
        },
      ],
    });
    const app = await buildCompletionServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", stream: true },
    });

    expect(response.statusCode).toBe(200);
    const chunks = parseSseJson<StreamChunk>(response.body).map((frame) => frame.json);
    const finish = chunks.find((chunk) => chunk.choices[0]?.finish_reason === "stop");
    expect(finish?.x_opencode).toEqual({ cost: 0.25 });

    // A turn with no reported cost keeps exactly its previous frame shape.
    const plainCtx = createTestContext({ script: textScript });
    const plainApp = await buildCompletionServer(plainCtx);
    const plain = await plainApp.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: { model: MODEL, prompt: "Say hello", stream: true },
    });
    const plainFinish = parseSseJson<StreamChunk>(plain.body)
      .map((frame) => frame.json)
      .find((chunk) => chunk.choices[0]?.finish_reason === "stop");
    expect(plainFinish?.x_opencode).toBeUndefined();

    await app.close();
    await plainApp.close();
  });
});
