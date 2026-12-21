/**
 * Adapter features from the eleventh audit pass.
 *
 * F-07: the Responses input-token estimate charges multimodal parts and reports
 * a breakdown, and the Anthropic count endpoint keeps counting the media it
 * actually accepts (including the newer inline `content` document source).
 * F-10: Anthropic `document.source.type: "content"` and adaptive thinking are
 * accepted instead of failing Zod validation.
 */
import type { FastifyInstance } from "fastify";
import { afterEach, describe, expect, it } from "vitest";

import { reasoningFromThinking } from "../src/adapter/common/reasoning.js";
import { buildServer } from "../src/server.js";
import type { InternalRequest } from "../src/types/internal.js";
import { createTestContext, type TestContextOptions } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "deepseek-v4.1-flash-free";
const ADAPTIVE_MODEL = "seaglass-alpha-free";
/** 1x1 PNG, matching the fixture used by the Anthropic tests. */
const PNG_1X1 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

const apps: FastifyInstance[] = [];

afterEach(async () => {
  await Promise.all(apps.splice(0).map((app) => app.close()));
});

async function server(options: TestContextOptions = {}): Promise<FastifyInstance> {
  const app = await buildServer(createTestContext(options));
  apps.push(app);
  return app;
}

async function post(
  app: FastifyInstance,
  url: string,
  payload: object,
): Promise<{ statusCode: number; body: string }> {
  const response = await app.inject({
    method: "POST",
    url,
    headers: { ...AUTH, "content-type": "application/json" },
    payload,
  });
  return { statusCode: response.statusCode, body: response.body };
}

interface InputCountBody {
  object: string;
  input_tokens: number;
  x_opencode: {
    estimated: boolean;
    method: string;
    breakdown?: {
      prompt: number;
      image: number;
      document: number;
      audio: number;
      video: number;
      media: number;
      total: number;
    };
  };
}

async function countResponses(app: FastifyInstance, payload: object): Promise<InputCountBody> {
  const response = await post(app, "/v1/responses/input_tokens", payload);
  expect(response.statusCode).toBe(200);
  return JSON.parse(response.body) as InputCountBody;
}

const imageData = (bytes: number): string => `data:image/png;base64,${Buffer.alloc(bytes, 7).toString("base64")}`;

describe("F-07: Responses input_tokens media estimates", () => {
  it("charges an inline image and reports the breakdown", async () => {
    const app = await server();

    const textOnly = await countResponses(app, { model: MODEL, input: "Describe" });
    const withImage = await countResponses(app, {
      model: MODEL,
      input: [
        {
          role: "user",
          content: [
            { type: "input_text", text: "Describe" },
            { type: "input_image", image_url: imageData(150_000) },
          ],
        },
      ],
    });

    expect(withImage.x_opencode.method).toBe("mixed+media");
    expect(withImage.x_opencode.estimated).toBe(true);
    // 150_000 decoded bytes at the documented 750 bytes/token, plus the
    // low-detail image baseline.
    expect(withImage.x_opencode.breakdown?.image).toBe(285);
    expect(withImage.x_opencode.breakdown?.media).toBe(285);
    expect(withImage.x_opencode.breakdown?.prompt).toBe(textOnly.input_tokens);
    expect(withImage.input_tokens).toBe(textOnly.input_tokens + 285);
    expect(withImage.x_opencode.breakdown?.total).toBe(withImage.input_tokens);
  });

  it("charges a textual file with the bounded document estimate", async () => {
    const app = await server();
    const document = Buffer.from("a".repeat(3_000), "utf8").toString("base64");

    const body = await countResponses(app, {
      model: MODEL,
      input: [
        {
          role: "user",
          content: [
            { type: "input_text", text: "Read" },
            {
              type: "input_file",
              filename: "notes.txt",
              file_data: `data:text/plain;base64,${document}`,
            },
          ],
        },
      ],
    });

    expect(body.x_opencode.breakdown?.document).toBe(750);
    expect(body.x_opencode.breakdown?.media).toBe(750);
    expect(body.input_tokens).toBe(body.x_opencode.breakdown?.total);
  });

  it("charges audio and video parts by decoded bytes", async () => {
    const app = await server();
    const audio = Buffer.alloc(7_500, 1).toString("base64");
    const video = `data:video/mp4;base64,${Buffer.alloc(15_000, 2).toString("base64")}`;

    const body = await countResponses(app, {
      model: MODEL,
      input: [
        {
          role: "user",
          content: [
            { type: "input_text", text: "Listen" },
            { type: "input_audio", input_audio: { data: audio, format: "wav" } },
            { type: "video_url", video_url: video },
          ],
        },
      ],
    });

    expect(body.x_opencode.breakdown?.audio).toBe(10);
    expect(body.x_opencode.breakdown?.video).toBe(20);
    expect(body.x_opencode.breakdown?.media).toBe(30);
  });

  it("uses deterministic bounded fallbacks for remote media", async () => {
    const app = await server();
    const payload = {
      model: MODEL,
      input: [
        {
          role: "user",
          content: [
            { type: "input_image", image_url: "https://example.com/never-fetched.png" },
            { type: "input_file", filename: "report.pdf", file_url: "https://example.com/report.pdf" },
            { type: "video_url", video_url: { url: "https://example.com/clip.mp4" } },
          ],
        },
      ],
    };

    const first = await countResponses(app, payload);
    const second = await countResponses(app, payload);

    expect(first.x_opencode.breakdown?.image).toBe(1_024);
    expect(first.x_opencode.breakdown?.document).toBe(4_096);
    expect(first.x_opencode.breakdown?.video).toBe(16_384);
    expect(second.input_tokens).toBe(first.input_tokens);
  });

  it("counts media inside a function_call_output array", async () => {
    const app = await server();

    const body = await countResponses(app, {
      model: MODEL,
      input: [
        { role: "user", content: "Hi" },
        {
          type: "function_call_output",
          call_id: "call_1",
          output: [{ type: "input_image", image_url: imageData(150_000) }],
        },
      ],
    });

    expect(body.x_opencode.breakdown?.image).toBe(285);
    expect(body.input_tokens).toBe((body.x_opencode.breakdown?.prompt ?? 0) + 285);
  });

  it("charges only the media the attachment-count budget admits", async () => {
    const app = await server({ config: { maxAttachments: 1 } });
    const image = { type: "input_image", image_url: imageData(750) };

    const body = await countResponses(app, {
      model: MODEL,
      input: [
        {
          role: "user",
          content: [{ type: "input_text", text: "Compare" }, image, image],
        },
      ],
    });

    // 750 bytes → one byte-token plus the 85-token image baseline; the second
    // image is past the cap and keeps only its (empty) text placeholder.
    expect(body.x_opencode.breakdown?.image).toBe(86);
    expect(body.x_opencode.breakdown?.media).toBe(86);
  });
});

interface AnthropicCountBody {
  input_tokens: number;
  x_opencode: {
    estimated: boolean;
    method: string;
    breakdown?: {
      prompt: number;
      image: number;
      document: number;
      audio: number;
      video: number;
      media: number;
      total: number;
    };
  };
}

async function countAnthropic(app: FastifyInstance, payload: object): Promise<AnthropicCountBody> {
  const response = await post(app, "/v1/messages/count_tokens", payload);
  expect(response.statusCode).toBe(200);
  return JSON.parse(response.body) as AnthropicCountBody;
}

describe("F-10: Anthropic inline content document source", () => {
  it("folds structured inline content like an inline text source", async () => {
    const app = await server();
    const messages = (contentSource: object) => [
      {
        role: "user",
        content: [
          { type: "text", text: "Read the report" },
          {
            type: "document",
            title: "Report",
            context: "Q3",
            source: contentSource,
          },
        ],
      },
    ];

    const content = await countAnthropic(app, {
      model: MODEL,
      messages: messages({
        type: "content",
        content: [
          { type: "text", text: "Line one" },
          { type: "text", text: "Line two" },
        ],
      }),
    });
    const text = await countAnthropic(app, {
      model: MODEL,
      messages: messages({ type: "text", media_type: "text/plain", data: "Line one\nLine two" }),
    });

    expect(content.input_tokens).toBe(text.input_tokens);
  });

  it("accepts the string form of content and folds it into the prompt", async () => {
    const captures: InternalRequest[] = [];
    const app = await server({ onRun: (request) => captures.push(request) });
    const payload = (stream: boolean) => ({
      model: MODEL,
      max_tokens: 64,
      stream,
      messages: [
        {
          role: "user",
          content: [
            { type: "document", source: { type: "content", content: "15 degrees" } },
          ],
        },
      ],
    });

    expect((await post(app, "/v1/messages", payload(false))).statusCode).toBe(200);
    expect((await post(app, "/v1/messages", payload(true))).statusCode).toBe(200);

    expect(captures).toHaveLength(2);
    expect(captures[0]?.messages[0]?.text).toContain("15 degrees");
    expect(captures[1]?.messages[0]?.text).toBe(captures[0]?.messages[0]?.text);
    expect(captures[0]?.messages.some((message) => (message.attachments ?? []).length > 0)).toBe(false);
  });

  it("folds inline content nested in a tool_result into the tool text", async () => {
    const captures: InternalRequest[] = [];
    const app = await server({ onRun: (request) => captures.push(request) });

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      messages: [
        { role: "user", content: "Look it up" },
        { role: "assistant", content: [{ type: "tool_use", id: "toolu_doc", name: "lookup", input: {} }] },
        {
          role: "user",
          content: [
            {
              type: "tool_result",
              tool_use_id: "toolu_doc",
              content: [
                { type: "text", text: "see" },
                {
                  type: "document",
                  source: { type: "content", content: [{ type: "text", text: "15 degrees" }] },
                },
              ],
            },
          ],
        },
      ],
    });

    expect(response.statusCode).toBe(200);
    const tool = captures[0]?.messages.at(-1);
    expect(tool?.role).toBe("tool");
    expect(tool?.text).toContain("see");
    expect(tool?.text).toContain("15 degrees");
  });

  it("rejects an image nested in a content source instead of dropping it", async () => {
    const app = await server();

    const response = await post(app, "/v1/messages", {
      model: MODEL,
      max_tokens: 64,
      messages: [
        {
          role: "user",
          content: [
            {
              type: "document",
              source: {
                type: "content",
                content: [
                  { type: "text", text: "see" },
                  { type: "image", source: { type: "base64", media_type: "image/png", data: PNG_1X1 } },
                ],
              },
            },
          ],
        },
      ],
    });

    expect(response.statusCode).toBe(400);
  });

  it("reports media breakdowns for the media it accepts", async () => {
    const app = await server();
    const image = Buffer.alloc(150_000, 3).toString("base64");

    const body = await countAnthropic(app, {
      model: MODEL,
      messages: [
        {
          role: "user",
          content: [
            { type: "text", text: "Describe" },
            { type: "image", source: { type: "base64", media_type: "image/png", data: image } },
          ],
        },
      ],
    });

    expect(body.x_opencode.method).toBe("mixed+media");
    expect(body.x_opencode.breakdown?.image).toBe(200);
    expect(body.x_opencode.breakdown?.media).toBe(200);
    expect(body.input_tokens).toBe(body.x_opencode.breakdown?.total);
  });
});

describe("F-10: Anthropic adaptive thinking", () => {
  it("maps adaptive thinking to enabled medium effort", () => {
    expect(reasoningFromThinking({ type: "adaptive" })).toEqual({ enabled: true, effort: "medium" });
    expect(reasoningFromThinking({ type: "adaptive", effort: "high" })).toEqual({ enabled: true, effort: "high" });
  });

  it("accepts adaptive thinking on both paths", async () => {
    const captures: InternalRequest[] = [];
    const app = await server({ onRun: (request) => captures.push(request) });
    const payload = (stream: boolean) => ({
      model: ADAPTIVE_MODEL,
      max_tokens: 64,
      stream,
      thinking: { type: "adaptive" },
      messages: [{ role: "user", content: "Think about it" }],
    });

    expect((await post(app, "/v1/messages", payload(false))).statusCode).toBe(200);
    expect((await post(app, "/v1/messages", payload(true))).statusCode).toBe(200);

    expect(captures).toHaveLength(2);
    for (const request of captures) {
      expect(request.reasoning).toEqual({ enabled: true, effort: "medium" });
    }
  });

  it("lets output_config.effort refine adaptive thinking", async () => {
    const captures: InternalRequest[] = [];
    const app = await server({ onRun: (request) => captures.push(request) });

    const response = await post(app, "/v1/messages", {
      model: ADAPTIVE_MODEL,
      max_tokens: 64,
      thinking: { type: "adaptive" },
      output_config: { effort: "high" },
      messages: [{ role: "user", content: "Think hard" }],
    });

    expect(response.statusCode).toBe(200);
    expect(captures[0]?.reasoning).toEqual({ enabled: true, effort: "high" });
  });

  it("counts tokens for an adaptive thinking request", async () => {
    const app = await server();

    const body = await countAnthropic(app, {
      model: ADAPTIVE_MODEL,
      thinking: { type: "adaptive" },
      messages: [{ role: "user", content: "Think about it" }],
    });

    expect(body.input_tokens).toBeGreaterThan(0);
  });
});
