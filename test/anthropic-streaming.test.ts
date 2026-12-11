/**
 * Regressions for three Anthropic-surface audit findings on
 * `src/adapter/anthropic/messages.ts`:
 *
 *   - A-01: `stop_sequences` is bounded by the shared caps in
 *     `src/adapter/common/stop.ts` instead of an ad-hoc filter.
 *   - A-02: a mid-stream failure flushes the stop filter and closes the content
 *     block it left open before the terminal `error` frame.
 *   - A-06: the media blocks of a message are resolved through the bounded
 *     download pool of `resolveAttachments()` instead of one `Promise.all` fan-out.
 *
 * Everything runs against the scripted completion runner of
 * `test/helpers/context.ts`; the only real socket is the loopback media fixture
 * of the A-06 tests, because the pool size is only observable while downloads
 * are actually in flight.
 */
import { createServer } from "node:http";
import type { FastifyInstance } from "fastify";
import { afterEach, describe, expect, it } from "vitest";

import { parseAnthropicMessagesBody, toInternalRequest } from "../src/adapter/anthropic/messages.js";
import { ApiError } from "../src/errors.js";
import { buildServer } from "../src/server.js";
import type { CompletionEvent, InternalRequest } from "../src/types/internal.js";
import { createTestContext, parseSse, type TestContextOptions } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "deepseek-v4.1-flash-free";
const CANONICAL_MODEL = "opencode/deepseek-v4.1-flash-free";
/** 1x1 PNG, used by the loopback media fixture. */
const PNG_1X1 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

interface AnthropicErrorBody {
  type: string;
  error: { type: string; message: string };
}

interface StreamFrame {
  type: string;
  index?: number;
  content_block?: { type?: string };
  delta?: { type?: string; text?: string; stop_sequence?: string | null };
}

const apps: FastifyInstance[] = [];

afterEach(async () => {
  await Promise.all(apps.splice(0).map((app) => app.close()));
});

async function serverWith(options: TestContextOptions = {}): Promise<FastifyInstance> {
  const ctx = createTestContext(options);
  const app = await buildServer(ctx);
  apps.push(app);
  return app;
}

async function post(
  app: FastifyInstance,
  payload: unknown,
  headers: Record<string, string> = {},
): Promise<{ statusCode: number; body: string }> {
  const response = await app.inject({
    method: "POST",
    url: "/v1/messages",
    headers: { ...AUTH, "content-type": "application/json", ...headers },
    payload: payload as object,
  });
  return { statusCode: response.statusCode, body: response.body };
}

function startEvent(reasoningEnabled = false): CompletionEvent {
  return {
    kind: "start",
    sessionId: "ses_stream_regression",
    messageId: "msg_stream_regression",
    model: CANONICAL_MODEL,
    agent: "build",
    reusedSession: false,
    reasoningEnabled,
  };
}

function messageBody(extra: Record<string, unknown> = {}, stream = false): Record<string, unknown> {
  return {
    model: MODEL,
    max_tokens: 16,
    stream,
    messages: [{ role: "user", content: "hi" }],
    ...extra,
  };
}

/** JSON payloads of an SSE body, in frame order. */
function payloadsOf(body: string): StreamFrame[] {
  return parseSse(body).map((frame) => JSON.parse(frame.data) as StreamFrame);
}

/**
 * An `events` list that throws on its third pull.
 *
 * `ctx.completion.run()` yields the first two events and then rejects, which is
 * the outer-catch path of `streamAnthropicMessage()`: the response head is
 * already committed and a text block is open when the upstream stream dies.
 */
function explodingEvents(): CompletionEvent[] {
  let step = 0;
  const iterable: Iterable<CompletionEvent> = {
    [Symbol.iterator](): Iterator<CompletionEvent> {
      return {
        next(): IteratorResult<CompletionEvent> {
          step += 1;
          if (step === 1) return { done: false, value: startEvent() };
          if (step === 2) return { done: false, value: { kind: "text_delta", text: "partial", ordinal: 0 } };
          throw new Error("upstream event stream failed");
        },
      };
    },
  };
  return iterable as unknown as CompletionEvent[];
}

describe("stop_sequences caps (A-01)", () => {
  it("rejects more entries than the documented maximum with 400 invalid_request", async () => {
    const app = await serverWith();

    const response = await post(
      app,
      messageBody({
        stop_sequences: Array.from({ length: 17 }, (_unused, index) => `stop-${index}`),
      }),
    );

    expect(response.statusCode).toBe(400);
    const error = JSON.parse(response.body) as AnthropicErrorBody;
    expect(error.error.type).toBe("invalid_request_error");
    expect(error.error.message).toContain("stop_sequences");
    expect(error.error.message).toContain("at most 16");
  });

  it("rejects one entry past the length cap and a total past the size cap", async () => {
    const ctx = createTestContext();
    const body = (stop_sequences: string[]) =>
      parseAnthropicMessagesBody(messageBody({ stop_sequences }));

    await expect(
      toInternalRequest(body(["x".repeat(257)]), { ctx, model: MODEL }),
    ).rejects.toMatchObject({ code: "invalid_request", param: "stop_sequences" });

    await expect(
      toInternalRequest(body(Array.from({ length: 5 }, () => "x".repeat(250))), { ctx, model: MODEL }),
    ).rejects.toMatchObject({ code: "invalid_request", param: "stop_sequences" });
  });

  it("accepts the documented boundary and still drops empty entries", async () => {
    const ctx = createTestContext();
    const body = (stop_sequences: string[]) =>
      parseAnthropicMessagesBody(messageBody({ stop_sequences }));

    // 16 entries of 64 characters: exactly at both caps.
    const atCap = await toInternalRequest(
      body(Array.from({ length: 16 }, () => "x".repeat(64))),
      { ctx, model: MODEL },
    );
    expect(atCap.stop).toHaveLength(16);

    // An empty entry is dropped rather than rejected, so it can never match at
    // position 0 and truncate the whole turn.
    const emptied = await toInternalRequest(body(["", "END"]), { ctx, model: MODEL });
    expect(emptied.stop).toEqual(["END"]);
  });
});

describe("mid-stream failure closes the open block (A-02)", () => {
  it("emits content_block_stop before the terminal error frame", async () => {
    const events: CompletionEvent[] = [
      startEvent(),
      { kind: "text_delta", text: "partial", ordinal: 0 },
      { kind: "error", error: ApiError.unavailable("Model is unavailable.") },
    ];
    const app = await serverWith({ script: () => events });

    const response = await post(app, messageBody({}, true));

    expect(response.statusCode).toBe(200);
    const frames = parseSse(response.body);
    expect(frames.map((frame) => frame.event)).toEqual([
      "message_start",
      "content_block_start",
      "content_block_delta",
      "content_block_stop",
      "error",
    ]);

    const payloads = payloadsOf(response.body);
    const start = payloads.find((payload) => payload.type === "content_block_start");
    const stop = payloads.find((payload) => payload.type === "content_block_stop");
    expect(stop?.index).toBe(start?.index ?? -1);

    // The partial text still reaches the caller before the failure.
    const visible = payloads
      .filter((payload) => payload.delta?.type === "text_delta")
      .map((payload) => payload.delta?.text ?? "")
      .join("");
    expect(visible).toBe("partial");
  });

  it("flushes a withheld stop-sequence suffix before closing on error", async () => {
    const events: CompletionEvent[] = [
      startEvent(),
      { kind: "text_delta", text: "hello", ordinal: 0 },
      { kind: "error", error: ApiError.unavailable("Model is unavailable.") },
    ];
    const app = await serverWith({ script: () => events });

    // "END" makes the filter withhold the "lo" suffix that could still grow into
    // the delimiter. The failure must release it before the block closes instead
    // of losing it, and the caller still sees every character exactly once.
    const response = await post(app, messageBody({ stop_sequences: ["END"] }, true));

    expect(response.statusCode).toBe(200);
    const frames = parseSse(response.body);
    expect(frames.map((frame) => frame.event)).toEqual([
      "message_start",
      "content_block_start",
      "content_block_delta",
      "content_block_delta",
      "content_block_stop",
      "error",
    ]);

    const payloads = payloadsOf(response.body);
    const visible = payloads
      .filter((payload) => payload.delta?.type === "text_delta")
      .map((payload) => payload.delta?.text ?? "")
      .join("");
    expect(visible).toBe("hello");
  });

  it("closes the open block when the upstream stream throws mid-turn", async () => {
    const app = await serverWith({ script: () => explodingEvents() });

    const response = await post(app, messageBody({}, true));

    expect(response.statusCode).toBe(200);
    const frames = parseSse(response.body);
    expect(frames.map((frame) => frame.event)).toEqual([
      "message_start",
      "content_block_start",
      "content_block_delta",
      "content_block_stop",
      "error",
    ]);
    const payloads = payloadsOf(response.body);
    const start = payloads.find((payload) => payload.type === "content_block_start");
    const stop = payloads.find((payload) => payload.type === "content_block_stop");
    expect(stop?.index).toBe(start?.index ?? -1);
  });

  it("still answers with an HTTP status when the failure precedes the first frame", async () => {
    const events: CompletionEvent[] = [{ kind: "error", error: ApiError.unavailable("nope") }];
    const app = await serverWith({ script: () => events });

    const response = await post(app, messageBody({}, true));

    // No frame was written, so the failure is still a real HTTP status rather
    // than an SSE `error` frame.
    expect(response.statusCode).toBe(503);
    expect(response.body).not.toContain("event:");
    const error = JSON.parse(response.body) as AnthropicErrorBody;
    expect(error.error.type).toBe("overloaded_error");
  });
});

interface MediaFixture {
  /** `http://127.0.0.1:<port>` of the fixture. */
  readonly base: string;
  /** `127.0.0.1:<port>`, the prefix of every `Attachment.origin` it serves. */
  readonly originBase: string;
  /** Paths dialled so far, and the highest concurrent request count seen. */
  readonly state: { hits: string[]; maxConcurrent: number; inFlight: number };
  close(): Promise<void>;
}

/**
 * A loopback media fixture whose responses are held for `delayMs`.
 *
 * The hold is what makes the download-pool size observable: every request of a
 * fan-out is issued in one synchronous burst, so all of them are in flight long
 * before the first response of the burst is written, and the highest concurrent
 * count the fixture saw is the real fan-out width. A wait on the wall clock is
 * never asserted — only the counter — so a slow runner can only make the count
 * smaller, never let an over-wide fan-out pass.
 */
async function startMediaFixture(delayMs: number): Promise<MediaFixture> {
  const state = { hits: [] as string[], maxConcurrent: 0, inFlight: 0 };

  const server = createServer((request, response) => {
    state.inFlight += 1;
    state.maxConcurrent = Math.max(state.maxConcurrent, state.inFlight);
    state.hits.push(request.url ?? "");
    response.once("close", () => {
      state.inFlight -= 1;
    });
    setTimeout(() => {
      if (response.writableEnded || response.destroyed) return;
      response.writeHead(200, { "content-type": "image/png" });
      response.end(Buffer.from(PNG_1X1, "base64"));
    }, delayMs);
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (address === null || typeof address === "string") throw new Error("media fixture did not bind a TCP port");

  return {
    base: `http://127.0.0.1:${address.port}`,
    originBase: `127.0.0.1:${address.port}`,
    state,
    close: async () => {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

describe("pooled media resolution (A-06)", () => {
  it("resolves every block of a message through the documented pool of four", async () => {
    const fixture = await startMediaFixture(250);
    const capture: { request?: InternalRequest } = {};
    const app = await serverWith({
      // The fixture only exists on loopback, which the default configuration
      // refuses; this test is about the download pool.
      config: { allowPrivateMediaUrls: true },
      onRun: (request) => {
        capture.request = request;
      },
    });

    try {
      const response = await post(app, {
        ...messageBody(),
        messages: [
          {
            role: "user",
            content: Array.from({ length: 8 }, (_unused, index) => ({
              type: "image",
              source: { type: "url", url: `${fixture.base}/image-${index}.png` },
            })),
          },
        ],
      });

      expect(response.statusCode).toBe(200);
      // Every block is still resolved, in declaration order.
      const attachments = capture.request?.messages[0]?.attachments ?? [];
      expect(attachments.map((attachment) => attachment.origin)).toEqual(
        Array.from({ length: 8 }, (_unused, index) => `${fixture.originBase}/image-${index}.png`),
      );
      // Eight blocks, one pooled call: at most the documented four downloads are
      // ever in flight, and the pool is actually used (a serial resolver would
      // report one).
      expect(fixture.state.maxConcurrent).toBe(4);
    } finally {
      await fixture.close();
    }
  });

  it("announces a block the budget omits in declaration order", async () => {
    const fixture = await startMediaFixture(1);
    const capture: { request?: InternalRequest } = {};
    const app = await serverWith({
      config: { allowPrivateMediaUrls: true, maxAttachments: 2 },
      onRun: (request) => {
        capture.request = request;
      },
    });

    try {
      const response = await post(app, {
        ...messageBody(),
        messages: [
          {
            role: "user",
            content: ["a", "b", "c"].map((name) => ({
              type: "image",
              source: { type: "url", url: `${fixture.base}/${name}.png` },
            })),
          },
        ],
      });

      expect(response.statusCode).toBe(200);
      const attachments = capture.request?.messages[0]?.attachments ?? [];
      expect(attachments.map((attachment) => attachment.origin)).toEqual([
        `${fixture.originBase}/a.png`,
        `${fixture.originBase}/b.png`,
      ]);
      // The third block is announced as a placeholder instead of being dialled;
      // the placeholder keeps host plus pathname only, like `Attachment.origin`.
      expect(capture.request?.messages[0]?.text).toContain(`[image: ${fixture.originBase}/c.png]`);
      expect([...fixture.state.hits].sort()).toEqual(["/a.png", "/b.png"]);
    } finally {
      await fixture.close();
    }
  });

  it("announces an omitted url block without copying its credentials into the prompt", async () => {
    const fixture = await startMediaFixture(1);
    const capture: { request?: InternalRequest } = {};
    const app = await serverWith({
      config: { allowPrivateMediaUrls: true, maxAttachments: 1 },
      onRun: (request) => {
        capture.request = request;
      },
    });

    try {
      const response = await post(app, {
        ...messageBody(),
        messages: [
          {
            role: "user",
            content: [
              { type: "image", source: { type: "url", url: `${fixture.base}/a.png` } },
              // A credential in the userinfo and a signed token in the query: the
              // download never sends either, so the placeholder the model reads
              // for the omitted block must not copy them into the prompt.
              {
                type: "image",
                source: { type: "url", url: `http://user:sekret@${fixture.originBase}/b.png?token=s3cret` },
              },
            ],
          },
        ],
      });

      expect(response.statusCode).toBe(200);
      const text = capture.request?.messages[0]?.text ?? "";
      expect(text).toContain(`[image: ${fixture.originBase}/b.png]`);
      expect(text).not.toContain("sekret");
      expect(text).not.toContain("user:");
      expect(text).not.toContain("token");
      expect(text).not.toContain("http://");
    } finally {
      await fixture.close();
    }
  });

  it("falls back to the block type for a url placeholder it cannot parse", async () => {
    const fixture = await startMediaFixture(1);
    const capture: { request?: InternalRequest } = {};
    const app = await serverWith({
      config: { allowPrivateMediaUrls: true, maxAttachments: 1 },
      onRun: (request) => {
        capture.request = request;
      },
    });

    try {
      const response = await post(app, {
        ...messageBody(),
        messages: [
          {
            role: "user",
            content: [
              { type: "image", source: { type: "url", url: `${fixture.base}/a.png` } },
              { type: "image", source: { type: "url", url: "not a url" } },
            ],
          },
        ],
      });

      // The placeholder must not throw for a URL the parser rejects.
      expect(response.statusCode).toBe(200);
      expect(capture.request?.messages[0]?.text).toBe("[image]");
    } finally {
      await fixture.close();
    }
  });
});
