/**
 * Regression tests for accepted OpenAI-surface audit findings (round 5).
 *
 * Each `describe` block pins one finding id. The fixes already live in `src/`;
 * these tests fail against the pre-fix behaviour. Everything runs through the
 * scripted completion runner in `test/helpers/context.ts`, so no live OpenCode
 * server or network access is involved.
 */
import type { FastifyInstance } from "fastify";
import { afterEach, describe, expect, it, vi } from "vitest";

import { buildServer } from "../src/server.js";
import type { InternalRequest } from "../src/types/internal.js";
import { createTestContext, defaultModels, type TestContextOptions } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/deepseek-v4.1-flash-free";
/** Audio-capable catalogue entry; `/v1/responses` only accepts media the model declares. */
const AUDIO_MODEL = "opencode/mimo-v2.6-flash-free";
/**
 * 8 base64 bytes that decode to `ABCDEFGH`: no recognisable magic number, so the
 * MIME can only come from the `format` field and never from content sniffing.
 */
const UN_SNIFFABLE_AUDIO = "QUJDREVGR0g=";

const apps: FastifyInstance[] = [];

afterEach(async () => {
  await Promise.all(apps.splice(0).map((app) => app.close()));
});

async function makeApp(options: TestContextOptions = {}): Promise<FastifyInstance> {
  const app = await buildServer(createTestContext(options));
  apps.push(app);
  return app;
}

interface OpenAiError {
  error: { type: string; code: string; param: string | null; message: string };
}

describe("O1 models: GET /v1/models/{id} renders a disabled catalogue entry", () => {
  it("lists, renders and still refuses to run a model with enabled: false", async () => {
    const models = defaultModels().map((model) =>
      model.modelID === "big-pickle" ? { ...model, enabled: false } : model,
    );
    const app = await makeApp({ models });

    // The list must keep offering the entry; otherwise the single-entry 400 was
    // invisible and the two endpoints disagreed about the same model.
    const list = await app.inject({ method: "GET", url: "/v1/models", headers: AUTH });
    expect(list.statusCode).toBe(200);
    const listBody = list.json() as { data: Array<Record<string, unknown>> };
    const listed = listBody.data.find((entry) => entry["id"] === "opencode/big-pickle");
    expect(listed).toBeDefined();
    expect(listed?.["enabled"]).toBe(false);

    // The fix: the single-entry lookup used to answer `400 model_disabled` for a
    // model the list had just offered. It must render the identical shape.
    const single = await app.inject({ method: "GET", url: "/v1/models/big-pickle", headers: AUTH });
    expect(single.statusCode).toBe(200);
    const entry = single.json() as Record<string, unknown>;
    expect(entry["id"]).toBe("opencode/big-pickle");
    expect(entry["object"]).toBe("model");
    expect(entry["enabled"]).toBe(false);
    expect(entry).toEqual(listed);

    // The fix must not make a disabled model runnable.
    const completion = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: "opencode/big-pickle", messages: [{ role: "user", content: "hi" }] },
    });
    expect(completion.statusCode).toBe(400);
    expect((completion.json() as OpenAiError).error.code).toBe("model_disabled");
  });

  it("stays identical when the two requests straddle a second boundary", async () => {
    // `created` is derived from the request clock when upstream reports no release
    // time, so the comparison above used to fail whenever the list request and the
    // single-entry request landed in different seconds. The default fixture pins a
    // release time; this pins that the two renders cannot drift apart again.
    const app = await makeApp();
    let now = 1_792_195_200_500;
    const clock = vi.spyOn(Date, "now").mockImplementation(() => now);
    try {
      const list = await app.inject({ method: "GET", url: "/v1/models", headers: AUTH });
      now += 1_000;
      const single = await app.inject({ method: "GET", url: "/v1/models/big-pickle", headers: AUTH });
      const listed = (list.json() as { data: Array<Record<string, unknown>> }).data.find(
        (entry) => entry["id"] === "opencode/big-pickle",
      );
      expect(single.json()).toEqual(listed);
      expect((single.json() as Record<string, unknown>)["created"]).toBe(1_792_195_200);
    } finally {
      clock.mockRestore();
    }
  });
});

describe("O2 strict tool schemas are rejected, strict: false stays accepted", () => {
  it("rejects tools[].function.strict: true on /v1/chat/completions and names the param", async () => {
    const app = await makeApp();

    const rejected = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Use the tool." }],
        tools: [
          {
            type: "function",
            function: {
              name: "lookup",
              description: "Look something up",
              parameters: { type: "object", properties: {} },
              strict: true,
            },
          },
        ],
      },
    });

    expect(rejected.statusCode).toBe(400);
    const error = (rejected.json() as OpenAiError).error;
    expect(error.code).toBe("unsupported_parameter");
    expect(error.param).toBe("tools.function.strict");

    const accepted = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "Use the tool." }],
        tools: [
          {
            type: "function",
            function: {
              name: "lookup",
              description: "Look something up",
              parameters: { type: "object", properties: {} },
              strict: false,
            },
          },
        ],
      },
    });
    expect(accepted.statusCode).toBe(200);
  });

  it("rejects tools[].strict: true on /v1/responses and names the param", async () => {
    const app = await makeApp();

    const rejected = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: MODEL,
        input: "Use the tool.",
        tools: [{ type: "function", name: "lookup", description: "Look something up", strict: true }],
      },
    });

    expect(rejected.statusCode).toBe(400);
    const error = (rejected.json() as OpenAiError).error;
    expect(error.code).toBe("unsupported_parameter");
    expect(error.param).toBe("tools.strict");

    const accepted = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: MODEL,
        input: "Use the tool.",
        tools: [{ type: "function", name: "lookup", description: "Look something up", strict: false }],
      },
    });
    expect(accepted.statusCode).toBe(200);
  });
});

describe("O3 /v1/responses rejects the request fields it cannot honour", () => {
  it.each([
    ["conversation", { conversation: "conv_1" }, "conversation"],
    ["prompt", { prompt: { id: "p" } }, "prompt"],
    ["background", { background: true }, "background"],
  ])("rejects %s with 400 unsupported_parameter", async (_label, field, param) => {
    const app = await makeApp();

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: MODEL, input: "hi", ...field },
    });

    expect(response.statusCode).toBe(400);
    const error = (response.json() as OpenAiError).error;
    expect(error.code).toBe("unsupported_parameter");
    expect(error.param).toBe(param);

    // The harmless spellings stay accepted: `background: false` is synchronous,
    // and an explicit `null` means "unset" exactly like an omitted field.
    const accepted = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: MODEL,
        input: "hi",
        conversation: null,
        prompt: null,
        background: param === "background" ? false : null,
      },
    });
    expect(accepted.statusCode, `${param} null/false must stay accepted`).toBe(200);
  });
});

describe("O4 input_audio format normalisation is shared by both surfaces", () => {
  it("maps format: mp3 to audio/mpeg on /v1/responses", async () => {
    const captured: InternalRequest[] = [];
    const app = await makeApp({ onRun: (request) => captured.push(request) });

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: AUDIO_MODEL,
        input: [
          {
            role: "user",
            content: [
              { type: "input_text", text: "transcribe this" },
              { type: "input_audio", input_audio: { data: UN_SNIFFABLE_AUDIO, format: "mp3" } },
            ],
          },
        ],
      },
    });

    expect(response.statusCode).toBe(200);
    const attachment = captured[0]?.messages[0]?.attachments?.[0];
    expect(attachment?.kind).toBe("audio");
    // The short name used to become the non-IANA `audio/mp3` here while the chat
    // surface normalised it to `audio/mpeg`.
    expect(attachment?.mime).toBe("audio/mpeg");
    expect(attachment?.mime).not.toBe("audio/mp3");

    // The chat surface keeps the same internal MIME for the same short name.
    const chatCaptured: InternalRequest[] = [];
    const chatApp = await makeApp({ onRun: (request) => chatCaptured.push(request) });
    const chat = await chatApp.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: AUDIO_MODEL,
        messages: [
          {
            role: "user",
            content: [
              { type: "text", text: "transcribe this" },
              { type: "input_audio", input_audio: { data: UN_SNIFFABLE_AUDIO, format: "mp3" } },
            ],
          },
        ],
      },
    });
    expect(chat.statusCode).toBe(200);
    expect(chatCaptured[0]?.messages[0]?.attachments?.[0]?.mime).toBe("audio/mpeg");
  });
});

describe("O5 a malformed /v1/responses input item names its path", () => {
  it("answers 400 with a param starting at input.0 for a numeric content", async () => {
    const app = await makeApp();

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: MODEL, input: [{ role: "user", content: 5 }] },
    });

    expect(response.statusCode).toBe(400);
    const error = (response.json() as OpenAiError).error;
    expect(error.code).toBe("invalid_request");
    // Used to be exactly `"input"`, which identified neither the item nor field.
    // The branch is now selected from the item discriminator, so the union no
    // longer reports `input.0.type` for a malformed message.
    expect(error.param).toBe("input.0.content");
    expect(error.message).toContain("input.0");
  });
});

describe("O6 input_image with only file_id is an unsupported file reference", () => {
  it("answers 400 unsupported_file_reference and mentions file_id", async () => {
    const app = await makeApp();

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: MODEL,
        input: [
          {
            role: "user",
            content: [{ type: "input_text", text: "what is this?" }, { type: "input_image", file_id: "file-abc" }],
          },
        ],
      },
    });

    expect(response.statusCode).toBe(400);
    const error = (response.json() as OpenAiError).error;
    // Used to be the generic `invalid_request`.
    expect(error.code).toBe("unsupported_file_reference");
    expect(error.message).toContain("file_id");
  });
});
