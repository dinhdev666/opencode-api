/**
 * Regression tests for the OpenAI-side findings of the improvement round.
 *
 * A-01 — the caller-supplied `stop` list was unbounded, so the streamed filter
 * became quadratic per delta (and an empty entry truncated every answer to
 * nothing); the caps now live in `src/adapter/common/stop.ts`.
 * A-03 — a chat / Responses request whose messages all normalise to nothing ran
 * a billed turn on the literal `"Continue."` fallback and answered 200.
 * A-04 — the `/v1/responses` head frames reported an unresolved `x_opencode`
 * because the pulled `start` event was applied after them.
 *
 * Every test here fails without its fix.
 */
import { afterEach, describe, expect, it } from "vitest";
import { StopSequenceFilter, truncateAtStopSequences } from "../src/adapter/common/stop.js";
import { ApiError } from "../src/errors.js";
import { buildServer } from "../src/server.js";
import { EMPTY_USAGE, type CompletionEvent, type InternalRequest, type Usage } from "../src/types/internal.js";
import { createTestContext, parseSseJson } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/deepseek-v4.1-flash-free";
const PNG_BASE64 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
const PNG_DATA_URI = `data:image/png;base64,${PNG_BASE64}`;

const USAGE: Usage = { ...EMPTY_USAGE, inputTokens: 12, outputTokens: 4, totalTokens: 16 };

/** The scripted turn every accepted case runs. */
function script(request: InternalRequest): CompletionEvent[] {
  return [
    {
      kind: "start",
      sessionId: "ses_validation",
      messageId: "msg_validation",
      model: request.model,
      agent: "build",
      reusedSession: false,
      reasoningEnabled: false,
    },
    { kind: "text_delta", text: "Hello", ordinal: 0 },
    { kind: "end", finishReason: "stop", usage: USAGE, messageId: "msg_validation" },
  ];
}

interface OpenAiErrorBody {
  error: { code: string; param?: string };
}

/** The single SSE frame of `type`, when the stream produced one. */
function frameOfType<T>(body: string, type: string): T | undefined {
  return parseSseJson<T>(body).find((frame) => (frame.json as { type?: string }).type === type)?.json;
}

afterEach(() => {
  delete process.env["OPENCODE_REASONING_FIELD"];
});

describe("A-01 — caller-supplied stop delimiters are capped", () => {
  it("rejects more than 16 `stop` entries on the chat surface", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "hi" }],
        stop: Array.from({ length: 17 }, (_unused, index) => `delimiter-${index}`),
      },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as OpenAiErrorBody;
    expect(body.error.code).toBe("invalid_request");
    expect(body.error.param).toBe("stop");
    await app.close();
  });

  it("rejects a single `stop` entry longer than 256 characters", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "hi" }], stop: "x".repeat(257) },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as OpenAiErrorBody;
    expect(body.error.code).toBe("invalid_request");
    expect(body.error.param).toBe("stop");
    await app.close();
  });

  it("rejects a combined `stop` length over 1024 characters", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      // Five entries inside the per-entry cap, 1250 characters in total.
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: "hi" }],
        stop: Array.from({ length: 5 }, () => "y".repeat(250)),
      },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as OpenAiErrorBody;
    expect(body.error.code).toBe("invalid_request");
    expect(body.error.param).toBe("stop");
    await app.close();
  });

  it("rejects an unbounded `stop` list on the legacy completions surface too", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        prompt: "hi",
        stop: Array.from({ length: 17 }, (_unused, index) => `delimiter-${index}`),
      },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as OpenAiErrorBody;
    expect(body.error.code).toBe("invalid_request");
    expect(body.error.param).toBe("stop");
    await app.close();
  });

  it("keeps accepting a delimiter list exactly at the caps", async () => {
    const captured: InternalRequest[] = [];
    const app = await buildServer(createTestContext({ script, onRun: (request) => captured.push(request) }));
    // 16 entries × 64 characters = 1024 characters, the documented maximum.
    const stop = Array.from({ length: 16 }, () => "z".repeat(64));
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "hi" }], stop },
    });

    expect(response.statusCode).toBe(200);
    expect(captured[0]?.stop).toEqual(stop);
    await app.close();
  });

  it("does not truncate at an empty delimiter, on either path", () => {
    // `stop: ""` used to match at offset 0 on the streamed path, so the answer
    // was empty there while the buffered twin kept all of it.
    const filter = new StopSequenceFilter(["", "END"]);
    expect(filter.push("hello ENDtail")).toBe("hello ");
    expect(filter.matched).toBe(true);

    // The buffered twin already skipped empty entries; both paths must agree.
    expect(truncateAtStopSequences("hello ENDtail", ["", "END"])).toBe("hello ");

    // A filter built from empty entries only forwards everything: with no
    // delimiter there is no window to withhold, so text is released immediately.
    const noop = new StopSequenceFilter(["", ""]);
    expect(noop.push("kept")).toBe("kept");
    expect(noop.finish()).toBe("");
    expect(noop.matched).toBe(false);
  });

  it("truncates identically to the buffered scan when a delta carries the match", () => {
    // The filter withholds the delimiter window: text a delta contributed can
    // complete a match whose start was already emitted by an earlier delta, and
    // the buffered twin (`truncateAtStopSequences`) would have dropped that start.
    const cases: Array<{ deltas: string[]; stop: string[] }> = [
      { deltas: ["abcde"], stop: ["cde"] },
      { deltas: ["abc"], stop: ["bcd"] },
      { deltas: ["ab", "cd", "e"], stop: ["cde"] },
      { deltas: ["hello EN", "Dtail"], stop: ["END"] },
      { deltas: ["zzz", "abcde"], stop: ["cde"] },
    ];

    for (const { deltas, stop } of cases) {
      const filter = new StopSequenceFilter(stop);
      const streamed = deltas.map((delta) => filter.push(delta)).join("") + filter.finish();
      const buffered = truncateAtStopSequences(deltas.join(""), stop);
      expect(streamed, `deltas=${JSON.stringify(deltas)} stop=${JSON.stringify(stop)}`).toBe(buffered);
    }
  });

  it("agrees with the buffered scan over randomised deltas, sequences and splits", () => {
    // The invariant the two implementations must share, checked over the shapes a
    // real provider produces: arbitrary chunk boundaries, a delimiter that spans
    // one, and a delimiter that starts inside an already-emitted delta.
    const alphabet = "abc";
    const random = (length: number): string => {
      let value = "";
      for (let index = 0; index < length; index += 1) {
        value += alphabet[Math.floor(Math.random() * alphabet.length)];
      }
      return value;
    };

    for (let trial = 0; trial < 20_000; trial += 1) {
      const text = random(1 + Math.floor(Math.random() * 9));
      const sequence = random(1 + Math.floor(Math.random() * 3));
      const count = 1 + Math.floor(Math.random() * 4);
      const deltas: string[] = [];
      let position = 0;
      for (let index = 0; index < count && position < text.length; index += 1) {
        const take = index === count - 1 ? text.length - position : 1 + Math.floor(Math.random() * 3);
        deltas.push(text.slice(position, position + take));
        position += take;
      }
      if (position < text.length) deltas.push(text.slice(position));

      const filter = new StopSequenceFilter([sequence]);
      const streamed = deltas.map((delta) => filter.push(delta)).join("") + filter.finish();
      const label = JSON.stringify({ text, deltas, sequence });
      expect(streamed, label).toBe(truncateAtStopSequences(text, [sequence]));
    }
  });
});

describe("P-25 the applied stop delimiters are reported in x_opencode", () => {
  const SCRIPT: CompletionEvent[] = [
    {
      kind: "start",
      sessionId: "ses_stop_report",
      messageId: "msg_stop_report",
      model: MODEL,
      agent: "build",
      reusedSession: false,
      reasoningEnabled: false,
    },
    { kind: "text_delta", text: "hello ENDtail", ordinal: 0 },
    { kind: "end", finishReason: "stop", usage: USAGE, messageId: "msg_stop_report" },
  ];

  it("names the effective list on the chat buffered and streamed terminal payloads", async () => {
    const app = await buildServer(createTestContext({ script: () => SCRIPT }));
    const payload = { model: MODEL, messages: [{ role: "user", content: "hi" }], stop: ["END"] };

    const buffered = await app.inject({ method: "POST", url: "/v1/chat/completions", headers: AUTH, payload });
    expect(buffered.statusCode).toBe(200);
    const body = buffered.json() as { x_opencode: { stop?: string[] } };
    expect(body.x_opencode.stop).toEqual(["END"]);

    const streamed = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { ...payload, stream: true },
    });
    expect(streamed.statusCode).toBe(200);
    const terminal = parseSseJson<{ x_opencode?: { stop?: string[] } }>(streamed.body).at(-1);
    expect(terminal?.json.x_opencode?.stop).toEqual(["END"]);

    await app.close();
  });

  it("omits the key when the request declared no delimiter", async () => {
    const app = await buildServer(createTestContext({ script: () => SCRIPT }));
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "hi" }] },
    });

    expect(response.statusCode).toBe(200);
    expect((response.json() as { x_opencode: Record<string, unknown> }).x_opencode["stop"]).toBeUndefined();
    await app.close();
  });
});

describe("A-03 — a request whose content all drops is rejected", () => {
  it.each([
    ["an empty string", ""],
    ["null", null],
    ["an empty part array", []],
  ])("rejects a chat request whose only message has %s content", async (_label, content) => {
    const captured: InternalRequest[] = [];
    const app = await buildServer(createTestContext({ script, onRun: (request) => captured.push(request) }));
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content }] },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as OpenAiErrorBody;
    expect(body.error.code).toBe("invalid_request");
    expect(body.error.param).toBe("messages");
    // The caller must not have paid for an empty prompt.
    expect(captured).toHaveLength(0);
    await app.close();
  });

  it("rejects an all-empty chat request on the streamed path too", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: MODEL, messages: [{ role: "user", content: "" }], stream: true },
    });

    // No SSE head may be committed for a validation failure.
    expect(response.statusCode).toBe(400);
    expect(response.headers["content-type"]).toContain("application/json");
    expect(response.body).not.toContain("data:");
    await app.close();
  });

  it("still runs a tool_calls-only assistant message", async () => {
    const captured: InternalRequest[] = [];
    const app = await buildServer(createTestContext({ script, onRun: (request) => captured.push(request) }));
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
    expect(captured[0]?.messages).toHaveLength(1);
    expect(captured[0]?.messages[0]?.toolCalls).toEqual([{ id: "call_1", name: "lookup", arguments: "{}" }]);
    await app.close();
  });

  it("still runs a tool result", async () => {
    const captured: InternalRequest[] = [];
    const app = await buildServer(createTestContext({ script, onRun: (request) => captured.push(request) }));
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
          { role: "tool", tool_call_id: "call_1", name: "lookup", content: "42" },
        ],
      },
    });

    expect(response.statusCode).toBe(200);
    expect(captured[0]?.messages.map((message) => message.role)).toEqual(["assistant", "tool"]);
    expect(captured[0]?.messages[1]?.toolCallId).toBe("call_1");
    await app.close();
  });

  it("still runs a media-only user message", async () => {
    const captured: InternalRequest[] = [];
    const app = await buildServer(createTestContext({ script, onRun: (request) => captured.push(request) }));
    const response = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: {
        model: MODEL,
        messages: [{ role: "user", content: [{ type: "image_url", image_url: { url: PNG_DATA_URI } }] }],
      },
    });

    expect(response.statusCode).toBe(200);
    expect(captured[0]?.messages[0]?.text).toBe("");
    expect(captured[0]?.messages[0]?.attachments).toHaveLength(1);
    await app.close();
  });

  it.each([
    ["an empty string", ""],
    ["an empty part array", []],
  ])("rejects a Responses input whose only item carries %s", async (_label, content) => {
    const captured: InternalRequest[] = [];
    const app = await buildServer(createTestContext({ script, onRun: (request) => captured.push(request) }));
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: MODEL, input: [{ role: "user", content }] },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as OpenAiErrorBody;
    expect(body.error.code).toBe("invalid_request");
    expect(body.error.param).toBe("input");
    expect(captured).toHaveLength(0);
    await app.close();
  });

  it("rejects a Responses input that only references an unreachable item", async () => {
    const captured: InternalRequest[] = [];
    const app = await buildServer(createTestContext({ script, onRun: (request) => captured.push(request) }));
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: MODEL, input: [{ type: "item_reference", id: "msg_never_stored" }] },
    });

    expect(response.statusCode).toBe(400);
    const body = response.json() as OpenAiErrorBody;
    expect(body.error.code).toBe("invalid_request");
    expect(body.error.param).toBe("input");
    expect(captured).toHaveLength(0);
    await app.close();
  });

  it("still runs a media-only Responses input item", async () => {
    const captured: InternalRequest[] = [];
    const app = await buildServer(createTestContext({ script, onRun: (request) => captured.push(request) }));
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: MODEL,
        input: [{ role: "user", content: [{ type: "input_image", image_url: PNG_DATA_URI }] }],
      },
    });

    expect(response.statusCode).toBe(200);
    expect(captured[0]?.messages[0]?.attachments).toHaveLength(1);
    await app.close();
  });

  it("still runs a Responses function_call_output", async () => {
    const captured: InternalRequest[] = [];
    const app = await buildServer(createTestContext({ script, onRun: (request) => captured.push(request) }));
    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: {
        model: MODEL,
        input: [{ type: "function_call_output", call_id: "call_1", output: "42" }],
      },
    });

    expect(response.statusCode).toBe(200);
    expect(captured[0]?.messages).toHaveLength(1);
    expect(captured[0]?.messages[0]?.role).toBe("tool");
    expect(captured[0]?.messages[0]?.toolCallId).toBe("call_1");
    await app.close();
  });
});

describe("A-04 — the Responses head frames carry the resolved session identity", () => {
  it("reports the pulled start event in response.created and response.in_progress", async () => {
    const app = await buildServer(
      createTestContext({
        script: () => [
          {
            kind: "start",
            sessionId: "ses_head",
            messageId: "msg_head",
            model: MODEL,
            agent: "plan",
            variant: "high",
            reusedSession: true,
            reasoningEnabled: false,
          },
          { kind: "text_delta", text: "Hi", ordinal: 0 },
          { kind: "end", finishReason: "stop", usage: USAGE, messageId: "msg_head" },
        ],
      }),
    );

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: MODEL, input: "hi", stream: true },
    });

    expect(response.statusCode).toBe(200);
    interface HeadFrame {
      response: {
        x_opencode: { session_id: string; agent: string; variant: string | null; reused_session: boolean };
      };
    }
    for (const type of ["response.created", "response.in_progress"]) {
      const frame = frameOfType<HeadFrame>(response.body, type);
      expect(frame, `${type} must be emitted`).toBeDefined();
      expect(frame?.response.x_opencode).toEqual({
        session_id: "ses_head",
        agent: "plan",
        variant: "high",
        reused_session: true,
        native_tool_calls: [],
        interrupted: false,
      });
    }

    // The terminal frame keeps the same identity.
    const completed = frameOfType<HeadFrame>(response.body, "response.completed");
    expect(completed?.response.x_opencode.session_id).toBe("ses_head");
    await app.close();
  });

  it("still commits no head when the first event is a pre-flight error", async () => {
    const app = await buildServer(
      createTestContext({
        script: () => [
          {
            kind: "error",
            error: ApiError.unavailable("OpenCode event stream is not connected.", {
              code: "event_stream_unavailable",
            }),
          },
        ],
      }),
    );

    const response = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers: AUTH,
      payload: { model: MODEL, input: "hi", stream: true },
    });

    expect(response.statusCode).toBe(503);
    expect(response.headers["content-type"]).toContain("application/json");
    expect(response.body).not.toContain("response.created");
    await app.close();
  });
});
