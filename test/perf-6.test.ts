/**
 * Regression tests for the performance/behaviour rewrites of the sixth pass.
 *
 * Each `describe` block pins one finding id. The fixes already live in `src/`;
 * these tests fail against the pre-fix behaviour. Route-level cases drive the
 * real Fastify app with `buildServer(ctx)` and `app.inject()`; the two cases
 * that observe code the scripted runner replaces (the cached join in
 * `runCompletion`, and frame construction) use a scripted event source and the
 * `SseWriter` double instead. No live OpenCode server or network access is
 * involved.
 */
import { EventEmitter } from "node:events";
import type { FastifyInstance, FastifyReply } from "fastify";
import { afterEach, describe, expect, it } from "vitest";

import { parseAnthropicCountTokensBody, toInternalRequest } from "../src/adapter/anthropic/messages.js";
import { createToolBridge, parseToolCallBody } from "../src/adapter/common/tools.js";
import { estimateConversationTokens, estimateTokens } from "../src/adapter/common/usage.js";
import { SseWriter } from "../src/http/sse.js";
import { createLogger } from "../src/logger.js";
import { resolveAttachment, type MediaSource } from "../src/media/resolve.js";
import { createMetrics } from "../src/metrics/registry.js";
import { buildServer } from "../src/server.js";
import {
  collectCompletion,
  renderPromptPreamble,
  renderPromptSections,
  runCompletion,
  type CompletionDeps,
} from "../src/upstream/completion.js";
import type { EventHub, EventListener } from "../src/upstream/events.js";
import { ModelRegistry } from "../src/upstream/models.js";
import { SessionStore } from "../src/upstream/sessions.js";
import type { OpencodeClient } from "../src/upstream/client.js";
import type { Config } from "../src/config.js";
import type { InternalRequest } from "../src/types/internal.js";
import type { OpencodeEvent } from "../src/types/opencode.js";
import { createTestContext, defaultModels, testConfig, type TestContextOptions } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "deepseek-v4.1-flash-free";
/** 1x1 PNG, matching the fixture the other surface tests use. */
const PNG_1X1 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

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

// ------------------------------------------------------------------- PERF-A1 ---

/**
 * The CJK ranges of `src/adapter/common/usage.ts`, spelled the same way.
 *
 * A reference walk must use the same character classes, otherwise "equivalence"
 * only proves that two different rules differ.
 */
const CJK_RANGES: ReadonlyArray<readonly [number, number]> = [
  [0x1100, 0x11ff],
  [0x3000, 0x303f],
  [0x3040, 0x30ff],
  [0x3130, 0x318f],
  [0x3400, 0x4dbf],
  [0x4e00, 0x9fff],
  [0xac00, 0xd7af],
  [0xf900, 0xfaff],
  [0xff00, 0xffef],
  [0x20000, 0x2ee5f],
  [0x2f800, 0x2fa1f],
  [0x30000, 0x323af],
];

function isCjkReference(codePoint: number): boolean {
  return CJK_RANGES.some(([start, end]) => codePoint >= start && codePoint <= end);
}

/**
 * The pre-rewrite `for…of` implementation, copied into the test.
 *
 * `for (const character of text)` iterates code points, so an astral character
 * is one iteration and never a surrogate pair.
 */
function referenceEstimateTokens(text: string): number {
  if (text.length === 0) return 0;
  let tokens = 0;
  let latinCharacters = 0;
  for (const character of text) {
    const codePoint = character.codePointAt(0) ?? 0;
    if (isCjkReference(codePoint)) tokens += 1;
    else latinCharacters += 1;
  }
  tokens += Math.ceil(latinCharacters / 4);
  return Math.max(1, tokens);
}

/** Deterministic PRNG so the generated corpus is identical on every run. */
function mulberry32(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4_294_967_296;
  };
}

const STRING_FRAGMENTS: readonly string[] = [
  "hello world",
  "The quick brown fox jumps over the lazy dog.",
  "1234567890",
  "  \t\n ",
  "a",
  // CJK ideographs, kana, CJK punctuation.
  "一",
  "漢字のテスト",
  "、。「」",
  "ひらがなカタカナ",
  "中文测试文本",
  // Hangul syllables, compatibility jamo and jamo.
  "한국어",
  "가나다라마바사",
  "\u3131\u314f",
  "\u1100\u1161\u11a8",
  // Astral pairs: emoji and a CJK extension B ideograph.
  "😀",
  "😀😀😀",
  "🚀🧪🎉",
  "\u{20000}",
  // Lone surrogates, which `for…of` yields as single code units.
  "\uD800",
  "\uDC00",
  "\uDBFF\uDFFF",
  "a\uD800b",
];

describe("PERF-A1 estimateTokens keeps the previous semantics after the indexed-scan rewrite", () => {
  it("matches a for…of reference implementation on 300+ generated strings", () => {
    const random = mulberry32(0x9e3779b9);
    const corpus: string[] = [""];
    for (let index = 0; index < 320; index += 1) {
      const parts: string[] = [];
      const length = 1 + Math.floor(random() * 6);
      for (let part = 0; part < length; part += 1) {
        const pick = STRING_FRAGMENTS[Math.floor(random() * STRING_FRAGMENTS.length)];
        if (pick !== undefined) parts.push(pick);
      }
      if (parts.length === 0) parts.push("x");
      corpus.push(parts.join(""));
    }
    // One long mixed body, so the scan is exercised past the small-string path.
    corpus.push(STRING_FRAGMENTS.join("").repeat(200));

    expect(corpus.length).toBeGreaterThan(300);
    for (const value of corpus) {
      expect(estimateTokens(value), JSON.stringify(value)).toBe(referenceEstimateTokens(value));
    }
  });

  it("pins the documented character classes and the one-token floor", () => {
    expect(estimateTokens("")).toBe(0);
    expect(estimateTokens("aaaa")).toBe(1);

    // The brief's literal `estimateTokens("一") > estimateTokens("aaaa")` cannot
    // hold: both are one token because the estimate never reports zero. What the
    // rule really promises is density — one CJK character costs what four ASCII
    // characters cost.
    expect(estimateTokens("一")).toBe(1);
    expect(estimateTokens("一".repeat(4))).toBeGreaterThan(estimateTokens("aaaa"));
    expect(estimateTokens("aaaaa")).toBeGreaterThan(estimateTokens("一"));

    // An astral emoji is ONE non-CJK character: four of them are four Latin
    // characters, i.e. one token, not the eight code units a `charCodeAt` loop
    // without surrogate awareness would count.
    expect(estimateTokens("😀")).toBe(1);
    expect(estimateTokens("😀".repeat(4))).toBe(1);
    expect(estimateTokens("😀".repeat(5))).toBe(2);

    // Hangul is one token per character, exactly like an ideograph (the ranges
    // used to omit it, so Korean was under-counted by roughly 4x).
    expect(estimateTokens("한")).toBe(1);
    expect(estimateTokens("한".repeat(4))).toBe(4);
  });
});

// ------------------------------------------------------------------- PERF-A2 ---

interface CountTokensResponse {
  input_tokens: number;
  x_opencode: { estimated: boolean; method: string };
}

/** The six-message body whose transcript share used to be charged twice. */
const SIX_MESSAGES = [
  { role: "user", content: "Please summarise the deployment runbook for the on-call engineer." },
  { role: "assistant", content: "The runbook covers the canary rollout, the health checks and the rollback path." },
  { role: "user", content: "Which health checks gate the promotion from canary to stable?" },
  { role: "assistant", content: "The liveness probe on /health and the readiness probe on /ready both have to pass." },
  { role: "user", content: "And what happens when the readiness probe keeps failing for ten minutes?" },
  { role: "assistant", content: "The rollout is halted, the canary is drained and the previous revision is restored." },
];

const AUDIT_TOOLS = [
  {
    name: "lookup",
    description: "Look a runbook section up by its stable identifier.",
    input_schema: {
      type: "object",
      properties: { section: { type: "string", description: "Stable section identifier." } },
      required: ["section"],
    },
  },
  {
    name: "file_ticket",
    description: "File a follow-up ticket for the on-call rotation.",
    input_schema: { type: "object", properties: { title: { type: "string" } }, required: ["title"] },
  },
];

describe("PERF-A2 count_tokens charges the conversation once, not once plus a replayed transcript", () => {
  it("counts the preamble only, and stays strictly below the pre-fix formula", async () => {
    const body = {
      model: MODEL,
      max_tokens: 256,
      messages: SIX_MESSAGES,
      tools: AUDIT_TOOLS,
    };
    const app = await makeApp();

    const response = await post(app, "/v1/messages/count_tokens", body);
    expect(response.statusCode).toBe(200);
    const wire = JSON.parse(response.body) as CountTokensResponse;
    // `max_tokens` travels in `unapplied` because this endpoint shares the
    // `/v1/messages` request schema and cannot apply the knob either; the two
    // endpoints must report the same list for the same body.
    expect(wire.x_opencode).toEqual({ estimated: true, method: "mixed", unapplied: ["max_tokens"] });

    // Rebuild exactly what `estimateRequestTokens()` charges, through the same
    // normalisation the route uses (`resolveMedia: false`).
    const parsed = parseAnthropicCountTokensBody(body);
    const internal = await toInternalRequest(parsed, {
      ctx: createTestContext(),
      model: `opencode/${MODEL}`,
      resolveMedia: false,
    });
    const parts = internal.messages.map((message) => {
      const fragments: string[] = [];
      if (message.text.length > 0) fragments.push(message.text);
      for (const call of message.toolCalls ?? []) fragments.push(`${call.name} ${call.arguments}`);
      return fragments.join("\n");
    });
    const bridge = createToolBridge(internal.tools, internal.toolChoice);
    const overhead = bridge.active ? internal.tools.length * 4 : 0;
    const conversation = estimateConversationTokens(parts);
    // `estimateRequestTokens()` sums the sections one by one. Joining them first
    // is not the same number: the `\n\n` separators add Latin characters to the
    // budget, which is worth one extra token for this body. The source is the
    // contract, so the independent computation sums the sections too.
    const preamble = renderPromptPreamble(internal.messages, bridge, internal.responseFormat).reduce(
      (total, section) => total + estimateTokens(section),
      0,
    );
    // The pre-fix estimate charged the replayed transcript on top of the
    // conversation, so every message was scanned (and counted) twice.
    const oldStyle =
      conversation +
      overhead +
      renderPromptSections(internal.messages, bridge, internal.responseFormat).reduce(
        (total, section) => total + estimateTokens(section),
        0,
      );

    expect(parts).toHaveLength(SIX_MESSAGES.length);
    expect(bridge.active).toBe(true);
    expect(
      renderPromptPreamble(internal.messages, bridge, internal.responseFormat).length,
    ).toBeGreaterThan(0);
    expect(wire.input_tokens).toBeLessThan(oldStyle);
    expect(wire.input_tokens).toBe(conversation + overhead + preamble);
  });

  it("keeps the single-message no-tools answer at 5", async () => {
    const app = await makeApp();
    const response = await post(app, "/v1/messages/count_tokens", {
      model: MODEL,
      messages: [{ role: "user", content: "hi" }],
    });
    expect(response.statusCode).toBe(200);
    expect((JSON.parse(response.body) as CountTokensResponse).input_tokens).toBe(5);
  });

  it("still charges a json_schema output_config.format above the same request without it", async () => {
    const app = await makeApp();
    const messages = [{ role: "user", content: "Emit the record." }];
    const properties: Record<string, { type: string; description: string }> = {};
    for (let index = 0; index < 40; index += 1) {
      properties[`field_${index}`] = {
        type: "string",
        description: `Description of field ${index} that the model has to respect when it fills the record.`,
      };
    }

    const plain = await post(app, "/v1/messages/count_tokens", { model: MODEL, messages });
    const withSchema = await post(app, "/v1/messages/count_tokens", {
      model: MODEL,
      messages,
      output_config: { format: { type: "json_schema", schema: { type: "object", properties } } },
    });

    expect(plain.statusCode).toBe(200);
    expect(withSchema.statusCode).toBe(200);
    const plainTokens = (JSON.parse(plain.body) as CountTokensResponse).input_tokens;
    const schemaTokens = (JSON.parse(withSchema.body) as CountTokensResponse).input_tokens;
    expect(schemaTokens).toBeGreaterThan(plainTokens);
  });
});

// ------------------------------------------------------------------- PERF-A3 ---

describe("PERF-A3 the comma-free fast path in the trailing-comma repair", () => {
  it("returns an empty array for a 2 MiB comma-free junk payload without throwing", () => {
    // The repair runs on every body that failed `JSON.parse`; a body with no
    // comma at all cannot contain a trailing comma, so the walk is skipped.
    const junk = "z".repeat(2 * 1024 * 1024);
    expect(junk).not.toContain(",");

    let calls: ReturnType<typeof parseToolCallBody> | undefined;
    expect(() => {
      calls = parseToolCallBody(junk);
    }).not.toThrow();
    expect(calls).toEqual([]);
  });

  it("skips nothing that mattered: a comma-free valid envelope still parses", () => {
    const calls = parseToolCallBody('{"name":"noop","arguments":{"x":1}}');
    expect(calls).toHaveLength(1);
    expect(calls[0]?.arguments).toBe('{"x":1}');
  });

  it("still repairs a genuine trailing comma inside the tool-call envelope", () => {
    const calls = parseToolCallBody('{"name":"echo","arguments":{"a":1,}}');
    expect(calls).toHaveLength(1);
    expect(calls[0]?.name).toBe("echo");
    expect(JSON.parse(calls[0]?.arguments ?? "null")).toEqual({ a: 1 });
  });

  it("does not rewrite a comma-bracket sequence inside a string value", () => {
    // The payload only fails to parse because of the comma before the final `}`.
    // A `/,\s*([}\]])/g` repair would also eat the `,}` the model put in the text.
    const calls = parseToolCallBody('{"name":"echo","arguments":{"x":"[,]","y":1,}}');
    expect(calls).toHaveLength(1);
    expect(JSON.parse(calls[0]?.arguments ?? "null")).toEqual({ x: "[,]", y: 1 });

    const spaced = parseToolCallBody('{"name":"echo","arguments":{"x":"a , } b",}}');
    expect(JSON.parse(spaced[0]?.arguments ?? "null")).toEqual({ x: "a , } b" });
  });
});

// ------------------------------------------------------------------- PERF-A4 ---

function mediaConfig(overrides: Partial<Config> = {}): Config {
  return testConfig({ maxAttachmentBytes: 1024, ...overrides });
}

/** Resolve a source and return the `ApiError` it rejected with. */
async function mediaFailure(source: MediaSource, config: Config): Promise<{ code: string; status: number }> {
  try {
    await resolveAttachment(source, config);
  } catch (error) {
    if (error instanceof Error && "code" in error && "status" in error) {
      return error as unknown as { code: string; status: number };
    }
    throw error;
  }
  throw new Error("expected the media resolution to fail");
}

describe("PERF-A4 the base64 shape predicate is unchanged after the traversal reduction", () => {
  it("accepts a valid padded payload and an unpadded payload", async () => {
    const padded = await resolveAttachment({ base64: "aGVsbG8=", mime: "text/plain" }, mediaConfig());
    expect(padded.data).toBe("aGVsbG8=");
    expect(padded.mime).toBe("text/plain");
    expect(padded.size).toBe(5);

    // An unpadded payload may end on a short quantum — two characters here, three
    // in the next case — and the attachment carries the canonical encoding of the
    // decoded bytes.
    const twoCharQuantum = await resolveAttachment({ base64: "aGVsbG", mime: "text/plain" }, mediaConfig());
    expect(twoCharQuantum.data).toBe(Buffer.from("aGVsbG", "base64").toString("base64"));
    expect(twoCharQuantum.size).toBe(4);
    expect(Buffer.from(twoCharQuantum.data, "base64").toString("utf8")).toBe("hell");

    const threeCharQuantum = await resolveAttachment({ base64: "aGVsbG8", mime: "text/plain" }, mediaConfig());
    expect(threeCharQuantum.data).toBe(Buffer.from("aGVsbG8", "base64").toString("base64"));
    expect(threeCharQuantum.size).toBe(5);
    expect(Buffer.from(threeCharQuantum.data, "base64").toString("utf8")).toBe("hello");
  });

  it("accepts a MIME-wrapped payload with CRLF line breaks", async () => {
    const wrapped = await resolveAttachment({ base64: "aGVs\r\nbG8=\r\n", mime: "text/plain" }, mediaConfig());
    expect(wrapped.data).toBe("aGVsbG8=");
    expect(wrapped.size).toBe(5);
  });

  it.each([
    ["a 5-character payload that ends on a single leftover character", "AAAAA"],
    ["a dangling padding character", "A=="],
    ["padding in the middle", "A=A="],
    ["a whitespace-only payload", "  \t\r\n "],
    ["a payload with a non-base64 character", "aGVsbG8*"],
  ])("rejects %s with invalid_attachment", async (_label, payload) => {
    const error = await mediaFailure({ base64: payload, mime: "text/plain" }, mediaConfig());
    expect(error.code).toBe("invalid_attachment");
    expect(error.status).toBe(400);
  });

  it("keeps the same verdicts for the data-URI twins", async () => {
    const accepted = await resolveAttachment(
      { dataUri: "data:text/plain;base64,aGVsbG8=" },
      mediaConfig(),
    );
    expect(accepted.data).toBe("aGVsbG8=");

    const unpadded = await resolveAttachment({ dataUri: "data:text/plain;base64,aGVsbG" }, mediaConfig());
    expect(unpadded.data).toBe(Buffer.from("aGVsbG", "base64").toString("base64"));

    for (const dataUri of [
      "data:text/plain;base64,AAAAA",
      "data:text/plain;base64,A==",
      "data:text/plain;base64,A=A=",
      "data:text/plain;base64,",
      "data:text/plain;base64,aGVsbG8*",
    ]) {
      const error = await mediaFailure({ dataUri }, mediaConfig());
      expect(error.code, dataUri).toBe("invalid_attachment");
      expect(error.status, dataUri).toBe(400);
    }
  });

  it("reports the encoded-length bound as attachment_too_large with status 400", async () => {
    const error = await mediaFailure({ base64: "A".repeat(4096), mime: "text/plain" }, mediaConfig());
    expect(error.code).toBe("attachment_too_large");
    expect(error.status).toBe(400);
  });
});

// ------------------------------------------------------------------- PERF-A5 ---

describe("PERF-A5 the counted media-part loop keeps the role rule", () => {
  it("accepts 2 000 user-side media parts and lets the attachment cap drop the excess", async () => {
    const cap = testConfig().maxAttachments;
    const captured: InternalRequest[] = [];
    const app = await makeApp({ onRun: (request) => captured.push(request) });
    const dataUri = `data:image/png;base64,${PNG_1X1}`;
    const parts = Array.from({ length: 2_000 }, () => ({ type: "image_url", image_url: { url: dataUri } }));

    const response = await post(app, "/v1/chat/completions", {
      model: `opencode/${MODEL}`,
      messages: [{ role: "user", content: parts }],
    });

    // `mediaPartCount()` is a counted loop, not `filter().length`, but it answers
    // the same number: 2 000 media parts on a `user` message are legal, so the
    // role rule does not reject the request. What bounds the media is the
    // per-request attachment budget, which admits `maxAttachments` (16 by
    // default) entries and reports the rest as omitted, so the turn still runs
    // and answers 200 instead of 400.
    expect(response.statusCode).toBe(200);
    const body = JSON.parse(response.body) as { choices?: unknown[] };
    expect(Array.isArray(body.choices)).toBe(true);
    expect(body.choices).toHaveLength(1);

    const attachments = captured[0]?.messages.flatMap((message) => message.attachments ?? []) ?? [];
    expect(attachments).toHaveLength(cap);
    expect(2_000 - cap).toBeGreaterThan(0);
  });

  it("still rejects a system or assistant message that carries a media part", async () => {
    const app = await makeApp();
    const media = [{ type: "image_url", image_url: { url: `data:image/png;base64,${PNG_1X1}` } }];

    for (const role of ["system", "assistant"] as const) {
      const response = await post(app, "/v1/chat/completions", {
        model: `opencode/${MODEL}`,
        messages: [
          { role: "user", content: "look" },
          { role, content: media },
        ],
      });

      expect(response.statusCode, `${role} must be rejected`).toBe(400);
      const error = JSON.parse(response.body) as { error: { code: string; param: string | null } };
      expect(error.error.code, role).toBe("invalid_request");
      expect(error.error.param, role).toBe("messages");
    }
  });
});

// ------------------------------------------------------------------- PERF-A6 ---

/** Minimal `ServerResponse` double: records every frame the writer emits. */
class RecordingRaw extends EventEmitter {
  readonly written: string[] = [];
  ended = false;

  write(chunk: string): boolean {
    this.written.push(chunk);
    return true;
  }

  writeHead(..._args: unknown[]): void {
    /* no-op */
  }

  flushHeaders(): void {
    /* no-op */
  }

  end(): void {
    this.ended = true;
  }

  destroy(): void {
    /* no-op */
  }
}

/** Frames emitted by one `send()` call on a fresh writer. */
function framesFrom(data: string | object, event?: string): string[] {
  const raw = new RecordingRaw();
  const reply = {
    raw,
    getHeaders: () => ({}),
    hijack: () => undefined,
  } as unknown as FastifyReply;
  const writer = new SseWriter(reply, { heartbeatMs: 0 });
  writer.open();
  writer.send(data, event);
  writer.close();
  return raw.written;
}

function dataLines(frame: string): string[] {
  return frame.split("\n").filter((line) => line.startsWith("data:"));
}

describe("PERF-A6 SseWriter.send frames are byte-identical after the single-line fast path", () => {
  it("frames an object payload as exactly one data line", () => {
    const frames = framesFrom({ ok: true });
    expect(frames).toEqual(['data: {"ok":true}\n\n']);
    expect(dataLines(frames.join(""))).toHaveLength(1);
  });

  it("emits one data line per line of a multi-line payload", () => {
    const frames = framesFrom("first\nsecond\nthird", "message");
    expect(frames).toEqual(["event: message\ndata: first\ndata: second\ndata: third\n\n"]);
    expect(dataLines(frames.join(""))).toHaveLength(3);
  });

  it("splits a lone CR into its own data line", () => {
    expect(framesFrom("a\rb")).toEqual(["data: a\ndata: b\n\n"]);
  });

  it("normalises CRLF without leaving a bare CR in the frame", () => {
    const frames = framesFrom("a\r\nb");
    expect(frames).toEqual(["data: a\ndata: b\n\n"]);
    expect(frames.join("")).not.toContain("\r");
  });

  it("keeps an empty payload as a single empty data line", () => {
    expect(framesFrom("", "message")).toEqual(["event: message\ndata: \n\n"]);
  });

  it("keeps an event name containing CRLF on a single event line", () => {
    const frame = framesFrom("payload", "message\r\ndata: injected").join("");
    expect(frame.split("\n").filter((line) => line.startsWith("event:"))).toHaveLength(1);
    expect(frame).not.toContain("\r");
    expect(frame).toContain("event: message  data: injected\n");
    expect(dataLines(frame)).toHaveLength(1);
  });
});

// ------------------------------------------------------------------- PERF-U1 ---

function upstreamEvent(type: string, data: Record<string, unknown>): OpencodeEvent {
  return { id: `evt_${type}`, type, data: { sessionID: "ses_test", ...data } };
}

/**
 * Completion dependencies whose upstream is a scripted `OpencodeEvent` list.
 *
 * `createTestContext({ script })` replaces `runCompletion()` with a fake runner,
 * so it cannot observe the cached join of `collectedTextSoFar()`. This harness
 * subscribes a fake `EventHub` and emits the scripted events from `prompt()`,
 * exactly like `test/completion.test.ts` does, so the real generator runs.
 */
function scriptedDeps(script: readonly OpencodeEvent[]): CompletionDeps {
  const config = testConfig({ modelCacheTtlMs: 60_000 });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });

  const listeners = new Map<string, Set<EventListener>>();
  const client = {
    listModels: async () => defaultModels(),
    listProviders: async () => [],
    listAgents: async () => [{ id: "build", name: "Build", mode: "primary", hidden: false, request: {} }],
    createSession: async () => ({
      id: "ses_test",
      projectID: "project_test",
      cost: 0,
      tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
      time: { created: 0, updated: 0 },
      location: { directory: "/tmp" },
    }),
    prompt: async (sessionId: string) => {
      queueMicrotask(() => {
        for (const event of script) {
          for (const listener of listeners.get(sessionId) ?? []) listener(event);
        }
      });
      return { id: "msg_user" };
    },
    interrupt: async (_sessionId: string) => undefined,
    deleteSession: async (_sessionId: string) => undefined,
  } as unknown as OpencodeClient;

  const events = {
    subscribe(sessionId: string, listener: EventListener) {
      const set = listeners.get(sessionId) ?? new Set<EventListener>();
      set.add(listener);
      listeners.set(sessionId, set);
      return () => set.delete(listener);
    },
    ensureConnected: async () => true,
    start: () => undefined,
    stop: async () => undefined,
    onReconnect: () => () => undefined,
  } as unknown as EventHub;

  const models = new ModelRegistry(client, config, log);
  const sessions = new SessionStore(config, log, metrics);

  return { client, events, models, sessions, config, log, metrics };
}

const USAGE_TOKENS = { input: 10, output: 2, reasoning: 1, cache: { read: 0, write: 0 } };

/** One two-step turn whose snapshots trail a later delta. */
function twoStepTurn(): OpencodeEvent[] {
  return [
    upstreamEvent("session.step.started", { assistantMessageID: "msg_s1", agent: "build" }),
    upstreamEvent("session.text.delta", { assistantMessageID: "msg_s1", ordinal: 0, delta: "ab" }),
    upstreamEvent("session.text.ended", { assistantMessageID: "msg_s1", ordinal: 0, text: "abc" }),
    upstreamEvent("session.reasoning.delta", { assistantMessageID: "msg_s1", ordinal: 0, delta: "th" }),
    upstreamEvent("session.reasoning.ended", { assistantMessageID: "msg_s1", ordinal: 0, text: "think" }),
    upstreamEvent("session.step.ended", { assistantMessageID: "msg_s1", finish: "tool-calls", tokens: USAGE_TOKENS }),
    upstreamEvent("session.step.started", { assistantMessageID: "msg_s2", agent: "build" }),
    upstreamEvent("session.text.delta", { assistantMessageID: "msg_s2", ordinal: 0, delta: "d" }),
    upstreamEvent("session.reasoning.delta", { assistantMessageID: "msg_s2", ordinal: 0, delta: "!" }),
    upstreamEvent("session.step.ended", { assistantMessageID: "msg_s2", finish: "stop", tokens: USAGE_TOKENS }),
    upstreamEvent("session.execution.succeeded", { assistantMessageID: "msg_s2" }),
  ];
}

function u1Request(): InternalRequest {
  return {
    surface: "openai.chat",
    model: "opencode/seaglass-alpha-free",
    messages: [{ role: "user", text: "Explain the cached join." }],
    stream: true,
    tools: [],
    reasoning: { enabled: true, effort: "high" },
  };
}

describe("PERF-U1 the cached join keeps text_end/reasoning_end values exact", () => {
  it("collects the turn across the snapshot and a later delta", async () => {
    const collected = await collectCompletion(u1Request(), scriptedDeps(twoStepTurn()));

    expect(collected.text).toBe("abcd");
    expect(collected.reasoning).toBe("think!");
    expect(collected.finishReason).toBe("stop");
  });

  it("streams a text_end that carries the accumulated text, never a stale cache", async () => {
    const deltas: string[] = [];
    const snapshots: string[] = [];
    // Text already delivered when each `text_end` arrives, so a snapshot that
    // lags behind the deltas (the stale cached join) fails the comparison.
    const textAtSnapshot: string[] = [];
    let streamed = "";

    for await (const event of runCompletion(u1Request(), scriptedDeps(twoStepTurn()))) {
      if (event.kind === "text_delta") {
        streamed += event.text;
        deltas.push(event.text);
      }
      if (event.kind === "text_end") {
        snapshots.push(event.text);
        textAtSnapshot.push(streamed);
      }
    }

    expect(deltas.join("")).toBe("abcd");
    // Step 1: deltas "ab" then the consolidated "abc" (the unseen "c" is emitted
    // through the delta channel), so the frame must say "abc", not the "ab" the
    // cache held before the snapshot was appended.
    expect(snapshots).toEqual(["abc", "abcd"]);
    for (const [index, snapshot] of snapshots.entries()) {
      expect(snapshot, `text_end #${index}`).toBe(textAtSnapshot[index]);
      expect("abcd".startsWith(snapshot), `text_end #${index} is a prefix`).toBe(true);
    }
  });

  it("streams a reasoning_end that carries the accumulated reasoning after a later delta", async () => {
    const deltas: string[] = [];
    const snapshots: string[] = [];
    const reasoningAtSnapshot: string[] = [];
    let streamed = "";

    for await (const event of runCompletion(u1Request(), scriptedDeps(twoStepTurn()))) {
      if (event.kind === "reasoning_delta") {
        streamed += event.text;
        deltas.push(event.text);
      }
      if (event.kind === "reasoning_end") {
        snapshots.push(event.text);
        reasoningAtSnapshot.push(streamed);
      }
    }

    expect(deltas.join("")).toBe("think!");
    expect(snapshots).toEqual(["think", "think!"]);
    for (const [index, snapshot] of snapshots.entries()) {
      expect(snapshot, `reasoning_end #${index}`).toBe(reasoningAtSnapshot[index]);
      expect("think!".startsWith(snapshot), `reasoning_end #${index} is a prefix`).toBe(true);
    }
  });
});
