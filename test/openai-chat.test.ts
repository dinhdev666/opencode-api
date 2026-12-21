/**
 * Unit tests for the OpenAI-compatible chat completions surface.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { ApiError } from "../src/errors.js";
import { buildServer } from "../src/server.js";
import { EMPTY_USAGE, type CompletionEvent, type InternalRequest, type Usage } from "../src/types/internal.js";
import { createTestContext, defaultScript, parseSse, parseSseJson, testConfig } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/deepseek-v4.1-flash-free";

const PNG_BASE64 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

/** What the fixture observed while it answered: the overlap, not the clock. */
interface PngFixtureObservation {
  /** Highest number of requests the fixture was answering at the same time. */
  maxConcurrent: number;
  /** Request paths in arrival order. */
  requests: string[];
}

/**
 * Serve one tiny PNG per request after `delayMs`, for `delayMs` long enough that
 * two overlapping downloads are provably simultaneous.
 *
 * `delayMs` is held open on the server side so concurrent requests overlap; the
 * tests assert that overlap on `observed.maxConcurrent` rather than on elapsed
 * wall-clock time. A shared CI runner can add tens of milliseconds of scheduling
 * latency to a fast request, so a margin of a few dozen milliseconds against the
 * serial sum flakes — it did, once, on the Windows CI job (123 ms against a
 * 120 ms bound), while the same tree passed everywhere else.
 */
async function startPngFixture(
  delayMs: number,
): Promise<{ origin: string; observed: PngFixtureObservation; close: () => Promise<void> }> {
  const body = Buffer.from(PNG_BASE64, "base64");
  const observed: PngFixtureObservation = { maxConcurrent: 0, requests: [] };
  let inFlight = 0;
  const server = http.createServer((request, response) => {
    inFlight += 1;
    observed.maxConcurrent = Math.max(observed.maxConcurrent, inFlight);
    observed.requests.push(request.url ?? "");
    // `close` fires once the response is finished or the connection is dropped,
    // whichever happens first, so the counter cannot drift upwards.
    response.once("close", () => {
      inFlight -= 1;
    });
    setTimeout(() => {
      response.writeHead(200, { "content-type": "image/png", "content-length": String(body.byteLength) });
      response.end(body);
    }, delayMs);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address() as AddressInfo;
  return {
    origin: `http://127.0.0.1:${address.port}`,
    observed,
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  };
}

const USAGE: Usage = { ...EMPTY_USAGE, inputTokens: 12, outputTokens: 4, totalTokens: 16 };

interface Chunk {
  id: string;
  object: string;
  created: number;
  model: string;
  choices: Array<{ index: number; delta: Record<string, unknown>; finish_reason: string | null }>;
  usage?: Record<string, unknown>;
  x_opencode?: Record<string, unknown>;
}

/** Terminal error frame: the OpenAI `error` object plus the gateway extension. */
interface ErrorFrame {
  error?: { message: string; type: string; code: string; param: string | null };
  x_opencode?: Record<string, unknown>;
  choices?: unknown;
  usage?: unknown;
}

interface ChatMessageBody {
  role: string;
  content: string | null;
  refusal?: string | null;
  tool_calls?: unknown[];
  reasoning_content?: string;
  reasoning?: string;
}

interface ChatBody {
  id: string;
  object: string;
  created: number;
  model: string;
  choices: Array<{
    index: number;
    finish_reason: string;
    message: ChatMessageBody;
  }>;
  usage: Record<string, unknown>;
  x_opencode: Record<string, unknown>;
}

function scriptOf(script: (request: InternalRequest) => CompletionEvent[]) {
  return createTestContext({ script });
}

afterEach(() => {
  delete process.env["OPENCODE_REASONING_FIELD"];
});

describe("response_format", () => {
  it("maps the JSON output formats onto the internal request", async () => {
    const captured: Array<InternalRequest | undefined> = [];
    const app = await buildServer(createTestContext({ onRun: (request) => captured.push(request) }));
    const send = async (response_format: unknown): Promise<void> => {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], response_format },
      });
      expect(response.statusCode).toBe(200);
    };

    await send({ type: "json_object" });
    await send({
      type: "json_schema",
      json_schema: { name: "answer", schema: { type: "object", properties: { ok: { type: "boolean" } } } },
    });
    await send({ type: "text" });

    expect(captured[0]?.responseFormat).toEqual({ type: "json_object" });
    expect(captured[1]?.responseFormat).toEqual({
      type: "json_schema",
      name: "answer",
      schema: { type: "object", properties: { ok: { type: "boolean" } } },
    });
    expect(captured[2]?.responseFormat).toBeUndefined();
  });

  it("rejects json_schema.strict: true instead of silently dropping it", async () => {
    // P7: `strict: true` promises server-enforced conformance the gateway cannot
    // provide (the schema is rendered into the prompt), so it is a 400 naming the
    // field — the same policy `logprobs` follows. `strict: false` keeps working.
    const app = await buildServer(createTestContext());
    const rejected = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        response_format: {
          type: "json_schema",
          json_schema: { name: "answer", schema: { type: "object" }, strict: true },
        },
      },
    });

    expect(rejected.statusCode).toBe(400);
    const error = (rejected.json() as { error: { code: string; param: string | null } }).error;
    expect(error.code).toBe("unsupported_parameter");
    expect(error.param).toBe("response_format.json_schema.strict");

    const accepted = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        response_format: {
          type: "json_schema",
          json_schema: { name: "answer", schema: { type: "object" }, strict: false },
        },
      },
    });
    expect(accepted.statusCode).toBe(200);
  });

  it("rejects an unmapped reasoning_effort instead of coercing it to medium", async () => {
    // P8: `reasoning_effort: "banana"` used to reach the orchestrator as
    // `{enabled: true, effort: "banana"}`, which `resolveVariant()` bucketed to
    // `medium`, silently turning thinking on. Aliases keep working.
    const app = await buildServer(createTestContext());
    const rejected = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], reasoning_effort: "banana" },
    });

    expect(rejected.statusCode).toBe(400);
    const error = (rejected.json() as { error: { code: string; param: string | null } }).error;
    expect(error.code).toBe("invalid_request");
    expect(error.param).toBe("reasoning_effort");

    const accepted = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], reasoning_effort: "x-high" },
    });
    expect(accepted.statusCode).toBe(200);
  });
});

describe("pure request validation (I-01)", () => {
  it("reports invalid tool, reasoning, format and tool_choice fields before resolving the model", async () => {
    // Every case pairs an invalid pure field with a nonexistent model. A 404
    // would mean the model lookup ran first; the gateway must answer the 400
    // that names the invalid field instead.
    const app = await buildServer(createTestContext());
    const base = {
      model: "opencode/does-not-exist",
      messages: [{ role: "user", content: "Hi" }],
    };
    const cases: Array<{ payload: Record<string, unknown>; code: string; param: string }> = [
      {
        payload: { tools: [{ type: "function", function: { name: "ping", parameters: "oops" } }] },
        code: "invalid_request",
        param: "tools.0.function.parameters",
      },
      {
        payload: { tools: [{ type: "computer", function: { name: "ping" } }] },
        code: "invalid_request",
        param: "tools.0.type",
      },
      {
        payload: { tools: [{ type: "function", function: { name: "ping", strict: true } }] },
        code: "unsupported_parameter",
        param: "tools.function.strict",
      },
      { payload: { reasoning_effort: "banana" }, code: "invalid_request", param: "reasoning_effort" },
      { payload: { reasoning: { effort: "banana" } }, code: "invalid_request", param: "reasoning.effort" },
      {
        payload: {
          response_format: { type: "json_schema", json_schema: { name: "answer", schema: { type: "object" }, strict: true } },
        },
        code: "unsupported_parameter",
        param: "response_format.json_schema.strict",
      },
      { payload: { tool_choice: "required" }, code: "invalid_request", param: "tool_choice" },
      {
        payload: {
          tools: [{ type: "function", function: { name: "declared" } }],
          tool_choice: { type: "function", function: { name: "undeclared" } },
        },
        code: "invalid_request",
        param: "tool_choice",
      },
      { payload: { stop: Array.from({ length: 17 }, (_, index) => `s${index}`) }, code: "invalid_request", param: "stop" },
      { payload: { n: 2 }, code: "invalid_request", param: "n" },
      {
        payload: {
          messages: [
            {
              role: "user",
              content: [{ type: "image_url", image_url: { url: "https://example.invalid/a.png", detail: "high" } }],
            },
          ],
        },
        code: "unsupported_parameter",
        param: "messages",
      },
      {
        payload: {
          messages: [{ role: "user", content: [{ type: "file", file: { file_id: "file-abc" } }] }],
        },
        code: "unsupported_file_reference",
        param: "messages",
      },
    ];

    for (const entry of cases) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: { ...base, ...entry.payload },
      });
      expect(response.statusCode, JSON.stringify(entry.payload)).toBe(400);
      const error = (response.json() as { error: { code: string; param: string | null } }).error;
      expect(error.code, JSON.stringify(entry.payload)).toBe(entry.code);
      expect(error.param, JSON.stringify(entry.payload)).toBe(entry.param);
    }
    await app.close();
  });

  it("rejects invalid pure fields before downloading remote media", async () => {
    const fixture = await startPngFixture(0);
    try {
      const ran: InternalRequest[] = [];
      const ctx = createTestContext({ config: { allowPrivateMediaUrls: true }, onRun: (request) => ran.push(request) });
      const app = await buildServer(ctx);
      const messages = [
        {
          role: "user",
          content: [
            { type: "text", text: "look" },
            { type: "image_url", image_url: { url: `${fixture.origin}/image.png` } },
          ],
        },
      ];
      const invalid: Array<Record<string, unknown>> = [
        { reasoning_effort: "banana" },
        { tools: [{ type: "function", function: { name: "ping", parameters: "oops" } }] },
        { tools: [{ type: "function", function: { name: "ping", strict: true } }] },
        { response_format: { type: "json_schema", json_schema: { name: "answer", schema: { type: "object" }, strict: true } } },
        { tool_choice: "required" },
        { stop: Array.from({ length: 17 }, (_, index) => `s${index}`) },
      ];

      for (const extra of invalid) {
        const response = await app.inject({
          method: "POST",
          url: "/v1/chat/completions",
          headers: AUTH,
          payload: { model: MODEL, messages, ...extra },
        });
        expect(response.statusCode, JSON.stringify(extra)).toBe(400);
      }

      expect(fixture.observed.requests).toEqual([]);
      expect(ran).toHaveLength(0);
      await app.close();
    } finally {
      await fixture.close();
    }
  });
});

describe("POST /v1/chat/completions (non-streaming)", () => {
  it("returns an OpenAI chat completion object", async () => {
    const app = await buildServer(createTestContext({ script: (request) => defaultScript(request) }));
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }] },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ChatBody;
    expect(body.id).toMatch(/^chatcmpl-/);
    expect(body.object).toBe("chat.completion");
    expect(body.model).toBe(MODEL);
    expect(body.created).toBeGreaterThan(0);
    expect(body.choices).toHaveLength(1);
    expect(body.choices[0]?.index).toBe(0);
    expect(body.choices[0]?.finish_reason).toBe("stop");
    expect(body.choices[0]?.message).toEqual({ role: "assistant", content: "Hello world", refusal: null });
    expect(body.usage).toEqual({
      prompt_tokens: 12,
      completion_tokens: 4,
      total_tokens: 16,
      completion_tokens_details: { reasoning_tokens: 0 },
      prompt_tokens_details: { cached_tokens: 0 },
    });
    expect(body.x_opencode).toMatchObject({
      session_id: "ses_test",
      agent: "build",
      variant: null,
      reused_session: false,
      reasoning: { enabled: false, note: null },
      native_tool_calls: [],
    });

    await app.close();
  });

  it("still accepts the compatibility fields it can honour", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        logprobs: false,
        store: false,
        modalities: ["text"],
        function_call: "none",
        functions: [],
        response_format: { type: "json_object" },
        service_tier: "auto",
        parallel_tool_calls: false,
        user: "user-1",
      },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ChatBody;
    expect(body.choices[0]?.message.content).toBe("Hello world");
    // `service_tier` is the one field among these that is accepted but cannot be
    // applied (OpenCode picks the upstream tier), so it is named in
    // `x_opencode.unapplied` instead of being echoed as honoured (P9).
    expect(body.x_opencode["unapplied"]).toEqual(["service_tier"]);
    await app.close();
  });

  it("records the generation knobs and names them in x_opencode.unapplied", async () => {
    const captured: InternalRequest[] = [];
    const app = await buildServer(createTestContext({ onRun: (request) => captured.push(request) }));
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        temperature: 0.5,
        top_p: 0.9,
        presence_penalty: 0.5,
        seed: 7,
        max_completion_tokens: 16,
      },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ChatBody;
    expect(captured[0]?.temperature).toBe(0.5);
    expect(captured[0]?.topP).toBe(0.9);
    expect(captured[0]?.maxTokens).toBe(16);
    // Stable order, and exactly the fields that were supplied.
    expect(body.x_opencode["unapplied"]).toEqual([
      "temperature",
      "top_p",
      "presence_penalty",
      "seed",
      "max_completion_tokens",
    ]);
    await app.close();
  });

  it("names max_output_tokens in x_opencode.unapplied", async () => {
    // The field was listed in `UNAPPLIED_ORDER` and documented in
    // `docs/API.md`, but it had no schema entry: zod stripped it before the
    // reporting path ran, so a caller that set the budget got a 200 with no
    // trace of it — the same defect the `best_of`/`suffix` entries record.
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        max_output_tokens: 55,
        temperature: 0.5,
      },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ChatBody;
    expect(body.x_opencode["unapplied"]).toEqual(["temperature", "max_output_tokens"]);
    await app.close();
  });

  it("reports x_opencode.interrupted on a cancelled buffered turn", async () => {
    // A cancelled turn is reported as `finish_reason: "stop"`, so the flag is
    // the only thing that tells a caller the answer was cut short. `/v1/responses`
    // and `/v1/messages` both carry it; the buffered chat body did not.
    const app = await buildServer(
      createTestContext({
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
          { kind: "end", finishReason: "cancelled", usage: USAGE, messageId: "msg_test" },
        ],
      }),
    );
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }] },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ChatBody;
    expect(body.choices[0]?.finish_reason).toBe("stop");
    expect(body.x_opencode["interrupted"]).toBe(true);

    // A completed turn says so explicitly rather than omitting the key, so a
    // client can branch on the value without a presence check.
    const plainApp = await buildServer(createTestContext());
    const plain = await plainApp.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }] },
    });
    expect((plain.json() as ChatBody).x_opencode["interrupted"]).toBe(false);
    await app.close();
    await plainApp.close();
  });

  it("reports x_opencode.cost on the buffered body (P-22)", async () => {
    // The orchestrator accumulates `session.step.ended.cost` and puts the total
    // on the collected result; the scripted collector in
    // `test/helpers/context.ts` does not aggregate it, so the field is attached
    // here to exercise the adapter in isolation.
    const ctx = createTestContext();
    const collect = ctx.completion.collect;
    ctx.completion.collect = async (request, deps, options) =>
      Object.assign(await collect(request, deps, options), { cost: 0.25 });

    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }] },
    });

    expect(response.statusCode).toBe(200);
    expect((response.json() as ChatBody).x_opencode["cost"]).toBe(0.25);

    // A turn that reported no cost adds nothing, so the payload shape of a
    // plain request is unchanged.
    const plainApp = await buildServer(createTestContext());
    const plain = await plainApp.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }] },
    });
    expect((plain.json() as ChatBody).x_opencode["cost"]).toBeUndefined();

    await app.close();
    await plainApp.close();
  });

  it("rejects every field that changes the response shape with 400 unsupported_parameter", async () => {
    const app = await buildServer(createTestContext());
    const rejections: Array<{ field: string; payload: Record<string, unknown>; param: string }> = [
      { field: "logprobs", payload: { logprobs: true }, param: "logprobs" },
      { field: "top_logprobs", payload: { top_logprobs: 3 }, param: "top_logprobs" },
      { field: "modalities", payload: { modalities: ["text", "audio"] }, param: "modalities" },
      { field: "audio", payload: { audio: { voice: "alloy" } }, param: "audio" },
      { field: "prediction", payload: { prediction: { type: "content", content: "x" } }, param: "prediction" },
      { field: "store", payload: { store: true }, param: "store" },
      { field: "web_search_options", payload: { web_search_options: {} }, param: "web_search_options" },
      { field: "functions", payload: { functions: [{ name: "lookup" }] }, param: "functions" },
      { field: "function_call", payload: { function_call: "auto" }, param: "function_call" },
      // Declared-but-unsupported fields used to be stripped by the schema, so
      // `best_of: 3` silently produced a single completion with a 200.
      { field: "best_of", payload: { best_of: 3 }, param: "best_of" },
      { field: "suffix", payload: { suffix: "XX" }, param: "suffix" },
    ];

    for (const { field, payload, param } of rejections) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], ...payload },
      });
      expect(response.statusCode, `${field} must be rejected`).toBe(400);
      const body = response.json() as { error: { code: string; param: string | null } };
      expect(body.error.code, `${field} must be unsupported_parameter`).toBe("unsupported_parameter");
      expect(body.error.param, `${field} must name itself`).toBe(param);
    }

    await app.close();
  });

  it("treats an explicit null best_of/suffix as unset", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        best_of: null,
        suffix: null,
      },
    });

    // Both fields stay in `NULLABLE_TOP_LEVEL_FIELDS`: no `best_of` was asked
    // for, so there is nothing to reject.
    expect(response.statusCode).toBe(200);
    await app.close();
  });

  it("rejects a non-auto image_url.detail instead of silently sending full media", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [
          {
            role: "user",
            content: [
              { type: "text", text: "what is this?" },
              { type: "image_url", image_url: { url: "data:image/png;base64,AAAA", detail: "low" } },
            ],
          },
        ],
      },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as { error: { code: string; param: string | null; message: string } };
    expect(body.error.code).toBe("unsupported_parameter");
    expect(body.error.param).toBe("messages");
    expect(body.error.message).toContain("detail");
    await app.close();
  });

  it("rejects media content parts on a role that cannot carry them", async () => {
    // P5: the orchestrator forwards attachments for user turns only, so media on
    // a `tool` / `system` / `developer` / `assistant` message used to be
    // downloaded, charged to the request budget and then dropped as an empty
    // message. The rejection happens before any fetch, so a `data:` URI is used
    // here only to keep the fixture offline — the point is the role.
    const app = await buildServer(createTestContext());
    const media = [{ type: "image_url", image_url: { url: `data:image/png;base64,${PNG_BASE64}` } }];
    const cases: Array<{ role: string; extra: Record<string, unknown> }> = [
      { role: "tool", extra: { tool_call_id: "call_1" } },
      { role: "system", extra: {} },
      { role: "developer", extra: {} },
      { role: "assistant", extra: {} },
    ];

    for (const { role, extra } of cases) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: {
          model: MODEL,
          messages: [
            { role: "user", content: "look" },
            { role, content: media, ...extra },
          ],
        },
      });
      expect(response.statusCode, `${role} must be rejected`).toBe(400);
      const body = response.json() as { error: { code: string; param: string | null } };
      expect(body.error.code, `${role} must be invalid_request`).toBe("invalid_request");
      expect(body.error.param, `${role} must name the messages field`).toBe("messages");
    }

    // The same media on a `user` turn still works: text-only fixtures need no
    // network because the attachment is inline.
    const accepted = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: media }] },
    });
    expect(accepted.statusCode).toBe(200);
    await app.close();
  });

  it("rejects a tool_choice naming an undeclared tool", async () => {
    // The adapter now mirrors the orchestrator's tool-bridge assertion as a
    // pure check before the model is resolved (see the I-01 block above).
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        tools: [{ type: "function", function: { name: "declared" } }],
        tool_choice: { type: "function", function: { name: "undeclared" } },
      },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as { error: { code: string; param: string | null } };
    expect(body.error.code).toBe("invalid_request");
    expect(body.error.param).toBe("tool_choice");
    await app.close();
  });

  it("rejects n != 1 with 400", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], n: 2 },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as { error: { code: string; param: string } };
    expect(body.error.param).toBe("n");
    await app.close();
  });

  it("rejects an unknown model with 404", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: "opencode/nope", messages: [{ role: "user", content: "Hi" }] },
    });

    expect(response.statusCode).toBe(404);
    expect((response.json() as { error: { code: string } }).error.code).toBe("model_not_found");
    await app.close();
  });

  it("rejects a body without messages", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL },
    });

    expect(response.statusCode).toBe(400);
    expect((response.json() as { error: { code: string } }).error.code).toBe("invalid_request");
    await app.close();
  });

  it("treats explicit null optionals as absent", async () => {
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ onRun: (request) => captured.push(request) });
    const app = await buildServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        stream: null,
        stream_options: null,
        temperature: null,
        top_p: null,
        max_tokens: null,
        max_completion_tokens: null,
        stop: null,
        n: null,
        reasoning_effort: null,
        reasoning: null,
        user: null,
        metadata: null,
        service_tier: null,
        parallel_tool_calls: null,
        seed: null,
        logprobs: null,
        logit_bias: null,
        presence_penalty: null,
        frequency_penalty: null,
        response_format: null,
        tools: null,
        tool_choice: null,
      },
    });

    expect(response.statusCode).toBe(200);
    const request = captured[0];
    expect(request?.stream).toBe(false);
    expect(request?.temperature).toBeUndefined();
    expect(request?.topP).toBeUndefined();
    expect(request?.maxTokens).toBeUndefined();
    expect(request?.stop).toBeUndefined();
    expect(request?.reasoning).toBeUndefined();
    expect(request?.responseFormat).toBeUndefined();
    expect(request?.toolChoice).toBeUndefined();
    expect(request?.parallelToolCalls).toBeUndefined();
    expect(request?.metadata).toBeUndefined();
    expect(request?.tools).toEqual([]);
    expect(request?.messages).toEqual([{ role: "user", text: "Hi" }]);

    await app.close();
  });

  it("still accepts a null messages[].content", async () => {
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ onRun: (request) => captured.push(request) });
    const app = await buildServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [
          {
            role: "assistant",
            content: null,
            tool_calls: [{ id: "call_1", type: "function", function: { name: "lookup", arguments: "{}" } }],
          },
        ],
      },
    });

    expect(response.statusCode).toBe(200);
    expect(captured[0]?.messages[0]?.text).toBe("");
    expect(captured[0]?.messages[0]?.toolCalls).toHaveLength(1);
    await app.close();
  });

  it("rejects role tool without a tool_call_id", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "tool", content: "42" }] },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as { error: { code: string; param: string } };
    expect(body.error.code).toBe("invalid_request");
    expect(body.error.param).toBe("messages");
    await app.close();
  });

  it("accepts role tool with a non-empty tool_call_id", async () => {
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ onRun: (request) => captured.push(request) });
    const app = await buildServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "tool", tool_call_id: "call_1", content: "42" }] },
    });

    expect(response.statusCode).toBe(200);
    expect(captured[0]?.messages[0]).toMatchObject({ role: "tool", text: "42", toolCallId: "call_1" });
    await app.close();
  });

  it("records parallel_tool_calls: false on the internal request", async () => {
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ onRun: (request) => captured.push(request) });
    const app = await buildServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        tools: [{ type: "function", function: { name: "ping" } }],
        parallel_tool_calls: false,
      },
    });

    expect(response.statusCode).toBe(200);
    expect(captured[0]?.parallelToolCalls).toBe(false);
    await app.close();
  });

  it("leaves parallelToolCalls unset when the caller did not send the flag", async () => {
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ onRun: (request) => captured.push(request) });
    const app = await buildServer(ctx);

    await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }] },
    });

    expect(captured[0]?.parallelToolCalls).toBeUndefined();
    await app.close();
  });

  it("includes cot-style reasoning_content when reasoning_effort is set", async () => {    const script = (request: InternalRequest): CompletionEvent[] => [
      {
        kind: "start",
        sessionId: "ses_reason",
        messageId: "msg_reason",
        model: request.model,
        variant: "high",
        agent: "build",
        reusedSession: false,
        reasoningEnabled: true,
      },
      { kind: "reasoning_delta", text: "Think", ordinal: 0 },
      { kind: "reasoning_delta", text: "ing", ordinal: 0 },
      { kind: "text_delta", text: "Answer", ordinal: 0 },
      { kind: "end", finishReason: "stop", usage: USAGE, messageId: "msg_reason" },
    ];
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ script, onRun: (request) => captured.push(request) });

    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], reasoning_effort: "high" },
    });

    const body = response.json() as ChatBody;
    expect(response.statusCode).toBe(200);
    expect(captured[0]?.reasoning).toEqual({ enabled: true, effort: "high" });
    expect(body.choices[0]?.message.reasoning_content).toBe("Thinking");
    expect(body.choices[0]?.message.content).toBe("Answer");
    expect(body.choices[0]?.message.reasoning).toBeUndefined();
    expect(body.x_opencode["reasoning"]).toEqual({ enabled: true, note: null });

    await app.close();
  });

  it("also emits the reasoning alias when OPENCODE_REASONING_FIELD=both", async () => {
    process.env["OPENCODE_REASONING_FIELD"] = "both";
    const script = (request: InternalRequest): CompletionEvent[] => [
      {
        kind: "start",
        sessionId: "ses_reason",
        messageId: "msg_reason",
        model: request.model,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: true,
      },
      { kind: "reasoning_delta", text: "cot", ordinal: 0 },
      { kind: "end", finishReason: "stop", usage: USAGE, messageId: "msg_reason" },
    ];
    const app = await buildServer(scriptOf(script));
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], reasoning: { effort: "low" } },
    });

    const message = (response.json() as ChatBody).choices[0]?.message;
    expect(message?.reasoning_content).toBe("cot");
    expect(message?.reasoning).toBe("cot");
    await app.close();
  });

  it("parses tool calls from a scripted event stream", async () => {
    const script = (request: InternalRequest): CompletionEvent[] => [
      {
        kind: "start",
        sessionId: "ses_tools",
        messageId: "msg_tools",
        model: request.model,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "tool_calls", calls: [{ id: "call_1", name: "get_weather", arguments: '{"city":"Hanoi"}' }] },
      { kind: "end", finishReason: "tool_calls", usage: USAGE, messageId: "msg_tools" },
    ];
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ script, onRun: (request) => captured.push(request) });

    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Weather?" }],
        tools: [
          {
            type: "function",
            function: {
              name: "get_weather",
              description: "Look up the weather",
              parameters: { type: "object", properties: { city: { type: "string" } } },
            },
          },
        ],
        tool_choice: "auto",
      },
    });

    const body = response.json() as ChatBody;
    expect(response.statusCode).toBe(200);
    expect(body.choices[0]?.finish_reason).toBe("tool_calls");
    expect(body.choices[0]?.message.content).toBeNull();
    expect(body.choices[0]?.message.tool_calls).toEqual([
      { id: "call_1", type: "function", function: { name: "get_weather", arguments: '{"city":"Hanoi"}' } },
    ]);
    expect(captured[0]?.tools).toEqual([
      {
        name: "get_weather",
        description: "Look up the weather",
        parameters: { type: "object", properties: { city: { type: "string" } } },
      },
    ]);

    await app.close();
  });

  it("defaults tool parameters to an empty object schema", async () => {
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ onRun: (request) => captured.push(request) });
    const app = await buildServer(ctx);

    await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        tools: [{ type: "function", function: { name: "ping" } }],
      },
    });

    expect(captured[0]?.tools).toEqual([{ name: "ping", parameters: { type: "object", properties: {} } }]);
    await app.close();
  });

  it("rejects a non-record tool parameters value instead of replacing it with an empty schema", async () => {
    // B-19: `parameters: "oops"`, `[]` or `null` used to be silently replaced
    // with `{type:"object",properties:{}}`, changing the caller's tool contract.
    // Defined non-record values are now a `400 invalid_request` naming the
    // exact field.
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ onRun: (request) => captured.push(request) });
    const app = await buildServer(ctx);

    for (const parameters of ["oops", [], null, 42, true] as const) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: {
          model: MODEL,
          messages: [{ role: "user", content: "Hi" }],
          tools: [{ type: "function", function: { name: "ping", parameters } }],
        },
      });

      expect(response.statusCode, JSON.stringify(parameters)).toBe(400);
      const error = (response.json() as { error: { type: string; code: string; param: string | null } }).error;
      expect(error.type).toBe("invalid_request_error");
      expect(error.code).toBe("invalid_request");
      expect(error.param).toBe("tools.0.function.parameters");
    }
    expect(captured).toHaveLength(0);
    await app.close();
  });

  it("names the offending tool index in a parameters error", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        tools: [
          { type: "function", function: { name: "ok", parameters: { type: "object" } } },
          { type: "function", function: { name: "bad", parameters: ["not", "a", "schema"] } },
        ],
      },
    });

    expect(response.statusCode).toBe(400);
    const error = (response.json() as { error: { code: string; param: string | null } }).error;
    expect(error.code).toBe("invalid_request");
    expect(error.param).toBe("tools.1.function.parameters");
    await app.close();
  });

  it("constrains tool.type to function when present", async () => {
    const app = await buildServer(createTestContext());

    for (const type of ["computer", "custom", 7, null] as const) {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: {
          model: MODEL,
          messages: [{ role: "user", content: "Hi" }],
          tools: [{ type, function: { name: "ping" } }],
        },
      });

      expect(response.statusCode, JSON.stringify(type)).toBe(400);
      const error = (response.json() as { error: { code: string; param: string | null } }).error;
      expect(error.code).toBe("invalid_request");
      expect(error.param).toBe("tools.0.type");
    }

    // `type` stays optional, and a record-valued `parameters` passes untouched.
    const accepted = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        tools: [{ function: { name: "ping", parameters: { type: "object", properties: { n: { type: "number" } } } } }],
      },
    });
    expect(accepted.statusCode).toBe(200);
    await app.close();
  });

  it("resolves media content parts into attachments", async () => {
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ onRun: (request) => captured.push(request) });
    const app = await buildServer(ctx);

    const pngDataUri =
      "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [
          {
            role: "user",
            content: [
              { type: "text", text: "what is this?" },
              { type: "image_url", image_url: { url: pngDataUri, detail: "auto" } },
              { type: "input_audio", input_audio: { data: Buffer.from("hello").toString("base64"), format: "wav" } },
              { type: "file", file: { filename: "notes.txt", file_data: "data:text/plain;base64,aGVsbG8=" } },
              { type: "document", document: { url: pngDataUri, filename: "shot.png" } },
            ],
          },
        ],
      },
    });

    expect(response.statusCode).toBe(200);
    const message = captured[0]?.messages[0];
    expect(message?.text).toBe("what is this?");
    const attachments = message?.attachments ?? [];
    expect(attachments).toHaveLength(4);
    expect(attachments[0]).toMatchObject({ kind: "image", mime: "image/png" });
    expect(attachments[1]?.kind).toBe("audio");
    expect(attachments[2]?.name).toBe("notes.txt");
    expect(attachments[3]?.name).toBe("shot.png");
    expect(attachments[3]?.kind).toBe("image");

    await app.close();
  });

  it("resolves a message's remote media parts concurrently, in declaration order", async () => {
    const DELAY_MS = 80;
    const fixture = await startPngFixture(DELAY_MS);
    try {
      const captured: InternalRequest[] = [];
      // The fixture listens on loopback, which is blocked by default (SSRF guard).
      const ctx = createTestContext({ config: { allowPrivateMediaUrls: true }, onRun: (request) => captured.push(request) });
      const app = await buildServer(ctx);

      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: {
          model: MODEL,
          messages: [
            {
              role: "user",
              content: [
                { type: "image_url", image_url: { url: `${fixture.origin}/first.png` } },
                { type: "image_url", image_url: { url: `${fixture.origin}/second.png` } },
              ],
            },
          ],
        },
      });

      expect(response.statusCode).toBe(200);
      const attachments = captured[0]?.messages[0]?.attachments ?? [];
      expect(attachments).toHaveLength(2);
      // Declaration order is preserved even though both downloads run at once.
      // `Attachment.origin` is `host + pathname` only (P16), so the scheme is
      // deliberately absent from the recorded value.
      const fixtureHost = new URL(fixture.origin).host;
      expect(attachments[0]?.origin).toBe(`${fixtureHost}/first.png`);
      expect(attachments[1]?.origin).toBe(`${fixtureHost}/second.png`);

      // Both downloads were open at the same time: the fixture was answering two
      // requests at once and received them in declaration order. A serial resolver
      // would never exceed one.
      expect(fixture.observed.maxConcurrent).toBe(2);
      expect(fixture.observed.requests).toEqual(["/first.png", "/second.png"]);

      await app.close();
    } finally {
      await fixture.close();
    }
  });

  it("downloads the attachments of different messages concurrently (one pool per request)", async () => {
    const DELAY_MS = 80;
    const fixture = await startPngFixture(DELAY_MS);
    try {
      const captured: InternalRequest[] = [];
      const ctx = createTestContext({ config: { allowPrivateMediaUrls: true }, onRun: (request) => captured.push(request) });
      const app = await buildServer(ctx);

      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: {
          model: MODEL,
          messages: [
            { role: "user", content: [{ type: "image_url", image_url: { url: `${fixture.origin}/first.png` } }] },
            { role: "assistant", content: "ok" },
            { role: "user", content: [{ type: "image_url", image_url: { url: `${fixture.origin}/second.png` } }] },
          ],
        },
      });

      expect(response.statusCode).toBe(200);
      const attachments = captured[0]?.messages.flatMap((message) => message.attachments ?? []) ?? [];
      // `Attachment.origin` is `host + pathname` only (P16).
      const fixtureHost = new URL(fixture.origin).host;
      expect(attachments.map((attachment) => attachment.origin)).toEqual([
        `${fixtureHost}/first.png`,
        `${fixtureHost}/second.png`,
      ]);
      // One pool per request: resolving message by message would serialise the
      // two downloads, so the fixture would never see them at the same time (and
      // the arrival order would be the message order either way).
      expect(fixture.observed.maxConcurrent).toBe(2);
      expect([...fixture.observed.requests].sort()).toEqual(["/first.png", "/second.png"]);

      await app.close();
    } finally {
      await fixture.close();
    }
  });

  it("fetches no more media than the request budget allows", async () => {
    const cap = testConfig().maxAttachments;
    const body = Buffer.from(PNG_BASE64, "base64");
    let fetched = 0;
    const server = http.createServer((_request, response) => {
      fetched += 1;
      response.writeHead(200, { "content-type": "image/png", "content-length": String(body.byteLength) });
      response.end(body);
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as AddressInfo;

    try {
      const captured: InternalRequest[] = [];
      const ctx = createTestContext({
        config: { allowPrivateMediaUrls: true },
        onRun: (request) => captured.push(request),
      });
      const app = await buildServer(ctx);

      const image = { type: "image_url", image_url: { url: `http://127.0.0.1:${port}/image.png` } };
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: {
          model: MODEL,
          messages: [
            { role: "user", content: Array.from({ length: cap }, () => image) },
            { role: "user", content: Array.from({ length: 5 }, () => image) },
          ],
        },
      });

      expect(response.statusCode).toBe(200);
      // The budget is per request, not per message: the extra parts are reported
      // in the prompt instead of being fetched, so the upstream sees exactly one
      // GET per admitted attachment.
      expect(fetched).toBe(cap);
      const attachments = captured[0]?.messages.flatMap((message) => message.attachments ?? []) ?? [];
      expect(attachments).toHaveLength(cap);
      const promptText = (captured[0]?.messages ?? []).map((message) => message.text).join("\n");
      expect(promptText).toContain("attachments omitted");
      // The omission is reported on the message that declared the extra parts,
      // with a message-local index (the first one), not the flat request index.
      expect(captured[0]?.messages[1]?.text).toContain("attachment #1");
      expect(captured[0]?.messages[0]?.text).not.toContain("attachments omitted");

      await app.close();
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("rejects a file part that only carries a file_id", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: [{ type: "file", file: { file_id: "file-abc" } }] }],
      },
    });

    expect(response.statusCode).toBe(400);
    expect((response.json() as { error: { code: string } }).error.code).toBe("unsupported_file_reference");
    await app.close();
  });

  it("normalises messages, headers and the stop field into the internal request", async () => {
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ onRun: (request) => captured.push(request) });
    const app = await buildServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: { ...AUTH, "x-conversation-id": "conv-1", "x-opencode-agent": "plan" },
      payload: {
        model: "deepseek-v4.1-flash-free",
        messages: [
          { role: "system", content: "be brief" },
          {
            role: "user",
            content: [
              { type: "text", text: "line one" },
              { type: "text", text: "line two" },
            ],
          },
          {
            role: "assistant",
            content: null,
            tool_calls: [{ id: "call_9", type: "function", function: { name: "lookup", arguments: '{"q":"x"}' } }],
          },
          { role: "tool", tool_call_id: "call_9", name: "lookup", content: "42" },
          { role: "user", content: "go" },
        ],
        stop: "END",
        temperature: 0.3,
        top_p: 0.9,
        max_completion_tokens: 128,
        tools: [{ type: "function", function: { name: "lookup" } }],
        tool_choice: { type: "function", function: { name: "lookup" } },
        metadata: { trace: "t1" },
      },
    });

    expect(response.statusCode).toBe(200);
    const request = captured[0];
    expect(request?.surface).toBe("openai.chat");
    expect(request?.model).toBe(MODEL);
    expect(request?.stream).toBe(false);
    expect(request?.conversationKey).toBe("conv-1");
    expect(request?.agent).toBe("plan");
    // The generation knobs are accepted and recorded; they are reported to the
    // caller through `x_opencode.unapplied` (covered by their own test).
    expect(request?.temperature).toBe(0.3);
    expect(request?.topP).toBe(0.9);
    expect(request?.maxTokens).toBe(128);
    expect(request?.stop).toEqual(["END"]);
    expect(request?.tools).toEqual([{ name: "lookup", parameters: { type: "object", properties: {} } }]);
    expect(request?.toolChoice).toEqual({ name: "lookup" });
    expect(request?.metadata).toEqual({ trace: "t1" });
    expect(request?.messages).toHaveLength(5);
    expect(request?.messages[1]?.text).toBe("line one\nline two");
    expect(request?.messages[2]?.text).toBe("");
    expect(request?.messages[2]?.toolCalls).toEqual([
      { id: "call_9", name: "lookup", arguments: '{"q":"x"}' },
    ]);
    expect(request?.messages[3]).toMatchObject({ role: "tool", text: "42", toolCallId: "call_9", name: "lookup" });

    await app.close();
  });

  it("truncates the visible answer at the first stop delimiter (buffered)", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        stop: [" world"],
      },
    });

    expect(response.statusCode).toBe(200);
    const body = response.json() as ChatBody;
    expect(body.choices[0]?.message.content).toBe("Hello");
    expect(body.choices[0]?.finish_reason).toBe("stop");
    await app.close();
  });

  it("truncates the visible answer at the first stop delimiter (streamed)", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        stop: ["lo w"],
        stream: true,
      },
    });

    expect(response.statusCode).toBe(200);
    const chunks = parseSseJson<Chunk>(response.body).map((frame) => frame.json);
    const text = chunks.map((chunk) => chunk.choices[0]?.delta?.["content"] ?? "").join("");
    // The delimiter spans the "Hello" / " world" delta boundary.
    expect(text).toBe("Hel");
    expect(chunks.at(-1)?.choices[0]?.finish_reason).toBe("stop");
    await app.close();
  });

  it("reports an errored turn as 502 upstream_error instead of a completed 200", async () => {
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        {
          kind: "start",
          sessionId: "ses_error_turn",
          messageId: "msg_error_turn",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        },
        { kind: "text_delta", text: "partial", ordinal: 0 },
        { kind: "end", finishReason: "error", usage: USAGE, messageId: "msg_error_turn" },
      ],
    });
    const app = await buildServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Go." }] },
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

describe("usage accounting", () => {
  // Reasoning tokens are a subset of completion tokens: 5 + 3 = 8.
  const REASONING_USAGE: Usage = {
    ...EMPTY_USAGE,
    inputTokens: 10,
    outputTokens: 5,
    reasoningTokens: 3,
    totalTokens: 18,
  };

  const usageScript = (request: InternalRequest): CompletionEvent[] => [
    {
      kind: "start",
      sessionId: "ses_usage",
      messageId: "msg_usage",
      model: request.model,
      agent: "build",
      reusedSession: false,
      reasoningEnabled: true,
    },
    { kind: "text_delta", text: "Answer", ordinal: 0 },
    { kind: "end", finishReason: "stop", usage: REASONING_USAGE, messageId: "msg_usage" },
  ];

  it("counts reasoning tokens inside completion_tokens in the buffered body", async () => {
    const app = await buildServer(createTestContext({ script: usageScript }));
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], reasoning_effort: "high" },
    });

    expect(response.statusCode).toBe(200);
    const usage = (response.json() as ChatBody).usage;
    expect(usage).toEqual({
      prompt_tokens: 10,
      completion_tokens: 8,
      total_tokens: 18,
      completion_tokens_details: { reasoning_tokens: 3 },
      prompt_tokens_details: { cached_tokens: 0 },
    });
    expect((usage["prompt_tokens"] as number) + (usage["completion_tokens"] as number)).toBe(usage["total_tokens"]);

    await app.close();
  });

  it("counts reasoning tokens inside completion_tokens in the streamed usage chunk", async () => {
    const app = await buildServer(createTestContext({ script: usageScript }));
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        reasoning_effort: "high",
        stream: true,
        stream_options: { include_usage: true },
      },
    });

    const chunks = parseSseJson<Chunk>(response.body).map((frame) => frame.json);
    const usage = chunks.at(-1)?.usage ?? {};
    expect(usage).toEqual({
      prompt_tokens: 10,
      completion_tokens: 8,
      total_tokens: 18,
      completion_tokens_details: { reasoning_tokens: 3 },
      prompt_tokens_details: { cached_tokens: 0 },
    });
    expect((usage["prompt_tokens"] as number) + (usage["completion_tokens"] as number)).toBe(usage["total_tokens"]);
    expect(parseSse(response.body).at(-1)?.data).toBe("[DONE]");

    await app.close();
  });

  it("counts the cache buckets inside prompt_tokens so cached_tokens stays a subset", async () => {
    // P4 regression. The upstream reports `input` as the non-cached bucket only
    // and carries the cache hits in `cache.read` / `cache.write`, so with
    // `prompt_tokens = inputTokens` the payload claimed 100 cached tokens out of
    // 5 prompt tokens and `total_tokens` ignored the cached prompt entirely.
    const cacheUsage: Usage = {
      ...EMPTY_USAGE,
      inputTokens: 5,
      cacheReadTokens: 100,
      cacheWriteTokens: 7,
      outputTokens: 2,
      totalTokens: 114,
    };
    const script = (request: InternalRequest): CompletionEvent[] => [
      {
        kind: "start",
        sessionId: "ses_cache",
        messageId: "msg_cache",
        model: request.model,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "text_delta", text: "Cached", ordinal: 0 },
      { kind: "usage", usage: cacheUsage },
      { kind: "end", finishReason: "stop", usage: cacheUsage, messageId: "msg_cache" },
    ];
    const app = await buildServer(createTestContext({ script }));

    const buffered = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }] },
    });
    expect(buffered.statusCode).toBe(200);
    const usage = (buffered.json() as ChatBody).usage;
    expect(usage).toEqual({
      prompt_tokens: 112,
      completion_tokens: 2,
      total_tokens: 114,
      completion_tokens_details: { reasoning_tokens: 0 },
      prompt_tokens_details: { cached_tokens: 100 },
    });
    expect((usage["prompt_tokens_details"] as { cached_tokens: number }).cached_tokens).toBeLessThanOrEqual(
      usage["prompt_tokens"] as number,
    );
    expect((usage["prompt_tokens"] as number) + (usage["completion_tokens"] as number)).toBe(
      usage["total_tokens"],
    );

    const streamed = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        stream: true,
        stream_options: { include_usage: true },
      },
    });
    const streamedUsage = parseSseJson<Chunk>(streamed.payload)
      .map((frame) => frame.json)
      .find((chunk) => chunk.usage !== undefined && chunk.usage !== null)?.usage ?? {};
    expect(streamedUsage).toEqual(usage);

    await app.close();
  });
});

describe("POST /v1/chat/completions (streaming)", () => {
  it("emits the chunk sequence and terminates with [DONE]", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        stream: true,
        stream_options: { include_usage: true },
      },
    });

    expect(response.statusCode).toBe(200);
    expect(response.headers["content-type"]).toContain("text/event-stream");

    const frames = parseSse(response.body);
    expect(frames.at(-1)?.data).toBe("[DONE]");

    const chunks = parseSseJson<Chunk>(response.body).map((frame) => frame.json);
    expect(chunks).toHaveLength(5);
    expect(new Set(chunks.map((chunk) => chunk.id)).size).toBe(1);
    expect(chunks.every((chunk) => chunk.object === "chat.completion.chunk")).toBe(true);
    expect(chunks.every((chunk) => chunk.model === MODEL)).toBe(true);

    expect(chunks[0]?.choices[0]?.delta).toEqual({ role: "assistant", content: "" });
    expect(chunks[0]?.choices[0]?.finish_reason).toBeNull();
    expect(chunks[1]?.choices[0]?.delta).toEqual({ content: "Hello" });
    expect(chunks[2]?.choices[0]?.delta).toEqual({ content: " world" });
    expect(chunks[3]?.choices[0]?.delta).toEqual({});
    expect(chunks[3]?.choices[0]?.finish_reason).toBe("stop");
    expect(chunks[4]?.choices).toEqual([]);
    expect(chunks[4]?.usage).toMatchObject({ prompt_tokens: 12, completion_tokens: 4, total_tokens: 16 });

    await app.close();
  });

  it("reports x_opencode.unapplied on the streamed finish chunk", async () => {
    // P-16: `docs/API.md` promises `unapplied` on every response, but the
    // streamed finish chunk carried no `x_opencode` at all while the buffered
    // body already named the ignored generation knobs.
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        temperature: 0.2,
        stream: true,
      },
    });

    expect(response.statusCode).toBe(200);
    const chunks = parseSseJson<Chunk>(response.body).map((frame) => frame.json);
    const finish = chunks.find((chunk) => chunk.choices[0]?.finish_reason === "stop");
    expect(finish?.x_opencode).toEqual({ unapplied: ["temperature"] });
    // Only the terminal chunk carries the extension, so every earlier chunk
    // keeps exactly its previous shape.
    expect(chunks[0]?.x_opencode).toBeUndefined();

    await app.close();
  });

  it("reports x_opencode.cost on the streamed finish chunk (P-22)", async () => {
    // The orchestrator accumulates `session.step.ended.cost` and reports it on
    // the terminal `end` event; a turn that produced none must stay unchanged.
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        ...defaultScript(request).slice(0, -1),
        { kind: "end", finishReason: "stop", usage: USAGE, messageId: "msg_test", cost: 0.25 },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    expect(response.statusCode).toBe(200);
    const chunks = parseSseJson<Chunk>(response.body).map((frame) => frame.json);
    const finish = chunks.find((chunk) => chunk.choices[0]?.finish_reason === "stop");
    expect(finish?.x_opencode).toEqual({ cost: 0.25 });
    expect(chunks[0]?.x_opencode).toBeUndefined();

    const plainApp = await buildServer(createTestContext());
    const plain = await plainApp.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
    });
    const plainChunks = parseSseJson<Chunk>(plain.body).map((frame) => frame.json);
    const plainFinish = plainChunks.find((chunk) => chunk.choices[0]?.finish_reason === "stop");
    expect(plainFinish?.x_opencode).toBeUndefined();

    await app.close();
    await plainApp.close();
  });

  it("carries usage: null on every chunk before the terminal usage chunk", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Hi" }],
        stream: true,
        stream_options: { include_usage: true },
      },
    });

    const chunks = parseSseJson<{ usage?: unknown }>(response.body).map((frame) => frame.json);
    // The OpenAI contract: with `include_usage`, every other chunk still carries
    // `usage: null` so a client can read the field unconditionally.
    for (const chunk of chunks.slice(0, -1)) {
      expect(chunk.usage).toBeNull();
    }
    expect(chunks.at(-1)?.usage).not.toBeNull();

    await app.close();
  });

  it("omits the usage chunk unless stream_options.include_usage is set", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    const chunks = parseSseJson<Chunk>(response.body).map((frame) => frame.json);
    expect(chunks).toHaveLength(4);
    expect(chunks.at(-1)?.choices[0]?.finish_reason).toBe("stop");
    await app.close();
  });

  it("streams reasoning_content deltas", async () => {
    const script = (request: InternalRequest): CompletionEvent[] => [
      {
        kind: "start",
        sessionId: "ses_stream_reason",
        messageId: "msg_stream_reason",
        model: request.model,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: true,
      },
      { kind: "reasoning_delta", text: "why", ordinal: 0 },
      { kind: "text_delta", text: "because", ordinal: 0 },
      { kind: "end", finishReason: "stop", usage: USAGE, messageId: "msg_stream_reason" },
    ];
    const app = await buildServer(scriptOf(script));
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true, reasoning_effort: "high" },
    });

    const chunks = parseSseJson<Chunk>(response.body).map((frame) => frame.json);
    expect(chunks[1]?.choices[0]?.delta).toEqual({ reasoning_content: "why" });
    expect(chunks[2]?.choices[0]?.delta).toEqual({ content: "because" });
    await app.close();
  });

  it("streams tool calls as complete argument chunks", async () => {
    const script = (request: InternalRequest): CompletionEvent[] => [
      {
        kind: "start",
        sessionId: "ses_stream_tools",
        messageId: "msg_stream_tools",
        model: request.model,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "tool_calls", calls: [{ id: "call_7", name: "lookup", arguments: '{"q":"x"}' }] },
      { kind: "end", finishReason: "tool_calls", usage: USAGE, messageId: "msg_stream_tools" },
    ];
    const app = await buildServer(scriptOf(script));
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    const chunks = parseSseJson<Chunk>(response.body).map((frame) => frame.json);
    expect(chunks[1]?.choices[0]?.delta).toEqual({
      tool_calls: [{ index: 0, id: "call_7", type: "function", function: { name: "lookup", arguments: '{"q":"x"}' } }],
    });
    expect(chunks[2]?.choices[0]?.finish_reason).toBe("tool_calls");
    await app.close();
  });

  it("reports a pre-stream failure with an HTTP status instead of a 200 SSE body", async () => {
    const ctx = createTestContext({
      script: () => {
        throw new Error("upstream exploded");
      },
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    expect(response.statusCode).toBe(500);
    expect((response.json() as { error: { type: string } }).error.type).toBe("api_error");
    await app.close();
  });

  it("streams native OpenCode tool activity as a named extension event when enabled", async () => {
    const script = (request: InternalRequest): CompletionEvent[] => [
      {
        kind: "start",
        sessionId: "ses_native",
        messageId: "msg_native",
        model: request.model,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "native_tool", activity: { id: "tool_1", name: "bash", status: "called", input: { command: "ls" } } },
      { kind: "text_delta", text: "done", ordinal: 0 },
      { kind: "end", finishReason: "stop", usage: USAGE, messageId: "msg_native" },
    ];
    const ctx = createTestContext({ config: testConfig({ exposeNativeTools: true }), script });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    const frames = parseSse(response.body);
    const native = frames.find((frame) => frame.event === "opencode.tool_call");
    expect(native).toBeDefined();
    expect(JSON.parse(native?.data ?? "{}")).toMatchObject({
      type: "opencode.tool_call",
      activity: { id: "tool_1", name: "bash" },
    });

    // Native activity never becomes an OpenAI tool call.
    const chunks = parseSseJson<Chunk>(response.body)
      .filter((frame) => frame.event === undefined)
      .map((frame) => frame.json);
    expect(chunks.some((chunk) => chunk.choices[0]?.delta?.["tool_calls"] !== undefined)).toBe(false);

    await app.close();
  });

  it("reports an error frame when the stream fails after the first chunk", async () => {
    const ctx = createTestContext({
      script: (request: InternalRequest) => [
        ...defaultScript(request),
        { kind: "error", error: ApiError.unavailable("upstream exploded") },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSseJson<{ error?: { message: string; type: string } }>(response.body);
    expect(frames.at(-1)?.json.error?.message).toBe("upstream exploded");
    expect(frames.at(-1)?.json.error?.type).toBe("api_error");
    await app.close();
  });

  it("ends an errored turn with an error frame and no finish chunk or [DONE]", async () => {
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        {
          kind: "start",
          sessionId: "ses_error_stream",
          messageId: "msg_error_stream",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        },
        { kind: "text_delta", text: "partial", ordinal: 0 },
        { kind: "end", finishReason: "error", usage: USAGE, messageId: "msg_error_stream" },
      ],
    });
    const app = await buildServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Go." }], stream: true },
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSseJson<{ error?: { code: string }; choices?: Chunk["choices"] }>(response.body);
    // Role chunk, one text delta, then the terminal error frame.
    expect(frames).toHaveLength(3);
    expect(frames.at(-1)?.json.error?.code).toBe("upstream_error");
    expect(frames.some((frame) => frame.json.choices?.[0]?.finish_reason === "stop")).toBe(false);
    expect(parseSse(response.body).some((frame) => frame.data === "[DONE]")).toBe(false);

    await app.close();
  });

  it("flushes stop-filter-held text through a content chunk before a mid-stream error frame", async () => {
    // B-11: the filter withholds a trailing lookahead that may still grow into
    // a delimiter. With `stop: " world"` the deltas release "Hello" and hold
    // " wor" (a prefix of the delimiter); that held tail must be flushed as a
    // normal content chunk before the error frame instead of being dropped.
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        {
          kind: "start",
          sessionId: "ses_stop_error",
          messageId: "msg_stop_error",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        },
        { kind: "text_delta", text: "Hello", ordinal: 0 },
        { kind: "text_delta", text: " wor", ordinal: 0 },
        { kind: "error", error: ApiError.unavailable("upstream exploded") },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true, stop: " world" },
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSseJson<Chunk & ErrorFrame>(response.body);
    const contentFrames = frames.filter((frame) => frame.json.error === undefined);
    const text = contentFrames.map((frame) => frame.json.choices[0]?.delta?.["content"] ?? "").join("");
    expect(text).toBe("Hello wor");
    expect(contentFrames.at(-1)?.json.choices[0]?.delta).toEqual({ content: " wor" });
    // Every flushed chunk is an ordinary content chunk, not a finish chunk.
    expect(contentFrames.every((frame) => frame.json.choices[0]?.finish_reason === null)).toBe(true);
    expect(frames.at(-1)?.json.error?.message).toBe("upstream exploded");
    expect(frames.at(-1)?.json.choices).toBeUndefined();
    expect(parseSse(response.body).some((frame) => frame.data === "[DONE]")).toBe(false);
    await app.close();
  });

  it("still suppresses a completed stop delimiter when the stream then fails", async () => {
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        {
          kind: "start",
          sessionId: "ses_stop_error_match",
          messageId: "msg_stop_error_match",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        },
        { kind: "text_delta", text: "Hello", ordinal: 0 },
        { kind: "text_delta", text: " world", ordinal: 0 },
        { kind: "error", error: ApiError.unavailable("upstream exploded") },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true, stop: " world" },
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSseJson<Chunk & ErrorFrame>(response.body);
    const text = frames
      .filter((frame) => frame.json.error === undefined)
      .map((frame) => frame.json.choices[0]?.delta?.["content"] ?? "")
      .join("");
    expect(text).toBe("Hello");
    expect(frames.at(-1)?.json.error?.message).toBe("upstream exploded");
    await app.close();
  });

  it("carries usage and cost in x_opencode on a mid-stream error frame without changing the OpenAI error object", async () => {
    // F-12: tokens and spend consumed before a mid-stream failure are reported
    // through the gateway extension, beside the untouched OpenAI error object.
    const failureUsage: Usage = { ...EMPTY_USAGE, inputTokens: 10, outputTokens: 3, totalTokens: 13 };
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        {
          kind: "start",
          sessionId: "ses_error_usage",
          messageId: "msg_error_usage",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        },
        { kind: "text_delta", text: "partial", ordinal: 0 },
        { kind: "usage", usage: failureUsage },
        { kind: "error", error: ApiError.unavailable("upstream exploded"), usage: failureUsage, cost: 0.125 },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    expect(response.statusCode).toBe(200);
    const frames = parseSseJson<Chunk & ErrorFrame>(response.body);
    const last = frames.at(-1)?.json;
    expect(last?.error).toEqual({
      message: "upstream exploded",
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
    // The extension sits beside the error object; no standard frame fields leak in.
    expect(last?.usage).toBeUndefined();
    expect(last?.choices).toBeUndefined();
    expect(parseSse(response.body).some((frame) => frame.data === "[DONE]")).toBe(false);
    await app.close();
  });

  it("carries usage and cost on the error frame of an errored turn", async () => {
    const failureUsage: Usage = { ...EMPTY_USAGE, inputTokens: 12, outputTokens: 4, totalTokens: 16 };
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        {
          kind: "start",
          sessionId: "ses_error_end",
          messageId: "msg_error_end",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        },
        { kind: "text_delta", text: "partial", ordinal: 0 },
        { kind: "end", finishReason: "error", usage: failureUsage, messageId: "msg_error_end", cost: 0.25 },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    expect(response.statusCode).toBe(200);
    const last = parseSseJson<Chunk & ErrorFrame>(response.body).at(-1)?.json;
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

  it("falls back to usage reported before a failure when the error event omits it", async () => {
    const failureUsage: Usage = { ...EMPTY_USAGE, inputTokens: 7, outputTokens: 2, totalTokens: 9 };
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        {
          kind: "start",
          sessionId: "ses_error_prior_usage",
          messageId: "msg_error_prior_usage",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        },
        { kind: "text_delta", text: "partial", ordinal: 0 },
        { kind: "usage", usage: failureUsage },
        { kind: "error", error: ApiError.unavailable("upstream exploded") },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    expect(response.statusCode).toBe(200);
    const last = parseSseJson<Chunk & ErrorFrame>(response.body).at(-1)?.json;
    expect(last?.x_opencode).toEqual({
      usage: {
        prompt_tokens: 7,
        completion_tokens: 2,
        total_tokens: 9,
        completion_tokens_details: { reasoning_tokens: 0 },
        prompt_tokens_details: { cached_tokens: 0 },
      },
    });
    await app.close();
  });

  it("keeps the bare error frame when a failure reports no usage or cost", async () => {
    const ctx = createTestContext({
      script: (request: InternalRequest): CompletionEvent[] => [
        {
          kind: "start",
          sessionId: "ses_error_bare",
          messageId: "msg_error_bare",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        },
        { kind: "text_delta", text: "partial", ordinal: 0 },
        { kind: "error", error: ApiError.unavailable("upstream exploded"), cost: 0 },
      ],
    });
    const app = await buildServer(ctx);
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    expect(response.statusCode).toBe(200);
    const last = parseSseJson<Chunk & ErrorFrame>(response.body).at(-1)?.json;
    expect(last?.error?.message).toBe("upstream exploded");
    // A zero cost is not spend, and no usage was reported: the frame keeps
    // exactly its previous `{ error }` shape.
    expect(last?.x_opencode).toBeUndefined();
    expect(Object.keys(last ?? {})).toEqual(["error"]);
    await app.close();
  });

  it("reports a first-event error with a real HTTP status", async () => {
    const ctx = createTestContext({
      script: (): CompletionEvent[] => [
        {
          kind: "error",
          error: ApiError.unavailable("OpenCode event stream is not connected.", {
            code: "event_stream_unavailable",
          }),
        },
      ],
    });
    const app = await buildServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    // A failure known before the first event must not commit the SSE head.
    expect(response.statusCode).toBe(503);
    expect(response.headers["content-type"]).toContain("application/json");
    expect((response.json() as { error: { code: string } }).error.code).toBe("event_stream_unavailable");

    await app.close();
  });
});

describe("POST /v1/embeddings", () => {
  it("always answers 501 not_implemented_error", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/embeddings",
      headers: AUTH,
      payload: { model: "text-embedding-3-small", input: "hello" },
    });

    expect(response.statusCode).toBe(501);
    const body = response.json() as { error: { type: string; code: string } };
    expect(body.error.code).toBe("not_implemented_error");
    expect(body.error.type).toBe("invalid_request_error");

    await app.close();
  });

  it("answers 501 without resolving a model or calling the upstream", async () => {
    // The documented contract is "no model resolution and no upstream call": a
    // test that only checks the 501 body would still pass if the route resolved
    // the model first (and answered 404 for an unknown one).
    const ctx = createTestContext();
    const listModels = vi.spyOn(ctx.client, "listModels");
    const resolve = vi.spyOn(ctx.models, "resolve");
    const app = await buildServer(ctx);

    const response = await app.inject({
      method: "POST",
      url: "/v1/embeddings",
      headers: AUTH,
      payload: { model: "no/such-model", input: "hello" },
    });

    expect(response.statusCode).toBe(501);
    expect((response.json() as { error: { code: string } }).error.code).toBe("not_implemented_error");
    expect(listModels).not.toHaveBeenCalled();
    expect(resolve).not.toHaveBeenCalled();

    await app.close();
  });
});

describe("streamed writer lifecycle (M-03)", () => {
  it("aborts the upstream turn when the SSE writer closes", async () => {
    // Only the Anthropic surface wired `writer.closedSignal` into the turn, so a
    // reader that stopped draining left the other three surfaces consuming (and
    // billing) provider quota into a closed socket.
    const ctx = createTestContext();
    let runnerSignal: AbortSignal | undefined;
    let framesProduced = 0;
    ctx.completion.run = async function* (request, _deps, options) {
      runnerSignal = options?.signal;
      yield {
        kind: "start",
        sessionId: "ses_writer",
        messageId: "msg_writer",
        model: request.model,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      };
      for (let index = 0; index < 10_000; index += 1) {
        if (options?.signal?.aborted === true) return;
        framesProduced += 1;
        yield { kind: "text_delta", text: "x", ordinal: 0 };
      }
    };

    const app = await buildServer(ctx);
    app.addHook("preHandler", async (_request, reply) => {
      const raw = reply.raw;
      // A socket that never drains, then dies: `closedSignal` must abort.
      raw.write = (() => false) as typeof raw.write;
      setTimeout(() => raw.emit("close"), 10);
    });

    // The socket death destroys the injected response, which is the point of the
    // test: the runner still has to observe the abort.
    await app
      .inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: { model: MODEL, messages: [{ role: "user", content: "Hi" }], stream: true },
      })
      .catch(() => undefined);

    expect(runnerSignal).toBeDefined();
    expect(runnerSignal?.aborted).toBe(true);
    // The producer stopped instead of walking the whole scripted turn.
    expect(framesProduced).toBeLessThan(10_000);

    await app.close();
  });
});
