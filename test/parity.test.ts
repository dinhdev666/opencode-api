/**
 * Streamed-vs-buffered parity for the four completion surfaces.
 *
 * `AGENTS.md` makes "both paths always" a non-negotiable invariant: a surface
 * that only handles one of them is otherwise caught by luck. Every case below
 * runs the *same* scripted turn — reasoning, answer text, one bridged tool call
 * and usage — twice, once with `stream: false` and once with `stream: true`, and
 * compares a canonical projection of the two responses: answer text, reasoning,
 * the assistant/message id contract, the finish/stop reason, usage totals and,
 * for `/v1/responses`, the `output[]` item order and ids.
 *
 * Gateway-generated ids are random per response, so `normaliseId()` collapses
 * their random suffix and the comparison asserts the documented id shape instead
 * of an impossible literal equality. Ids that originate upstream (the tool-call
 * id, the Anthropic thinking signature) are compared verbatim.
 */
import { describe, expect, it } from "vitest";
import { buildServer } from "../src/server.js";
import { EMPTY_USAGE, type CompletionEvent, type InternalRequest, type Usage } from "../src/types/internal.js";
import { createTestContext, parseSse, parseSseJson } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key", "content-type": "application/json" };
const MODEL = "opencode/deepseek-v4.1-flash-free";

/** Upstream ids the scripted turn reports; stable across both requests. */
const UPSTREAM_SESSION_ID = "ses_parity";
const UPSTREAM_MESSAGE_ID = "msg_parity";
const TOOL_CALL_ID = "call_parity";

const USAGE: Usage = {
  ...EMPTY_USAGE,
  inputTokens: 21,
  outputTokens: 9,
  reasoningTokens: 4,
  cacheReadTokens: 3,
  cacheWriteTokens: 1,
  totalTokens: 34,
};

/** The one turn every surface runs, streamed and buffered. */
function parityScript(request: InternalRequest): CompletionEvent[] {
  return [
    {
      kind: "start",
      sessionId: UPSTREAM_SESSION_ID,
      messageId: UPSTREAM_MESSAGE_ID,
      model: request.model,
      agent: "build",
      reusedSession: false,
      reasoningEnabled: true,
    },
    { kind: "reasoning_delta", text: "Let me ", ordinal: 0 },
    { kind: "reasoning_delta", text: "think.", ordinal: 0 },
    { kind: "text_delta", text: "The answer ", ordinal: 0 },
    { kind: "text_delta", text: "is 42.", ordinal: 0 },
    { kind: "tool_calls", calls: [{ id: TOOL_CALL_ID, name: "lookup", arguments: '{"q":"parity"}' }] },
    { kind: "usage", usage: USAGE },
    { kind: "end", finishReason: "tool_calls", usage: USAGE, messageId: UPSTREAM_MESSAGE_ID },
  ];
}

// ------------------------------------------------------------- projection ---

interface ToolCallView {
  id: string;
  name: string;
  arguments: string;
}

interface OutputItemView {
  type: string;
  id: string;
  callId: string | null;
}

interface CanonicalTurn {
  responseId: string;
  text: string;
  reasoning: string;
  finishReason: unknown;
  usage: unknown;
  toolCalls: ToolCallView[];
  /** `/v1/responses` only: `output[]` item order, ids and the stable call id. */
  outputItems?: OutputItemView[];
  /** `/v1/messages` only: the content-block contract, in order. */
  contentBlocks?: Array<Record<string, unknown>>;
}

/**
 * Collapse the random suffix of a gateway-generated id.
 *
 * The id itself cannot be equal across two HTTP requests, but the documented
 * shape must be: `chatcmpl-<hex>`, `cmpl-<hex>`, `resp_<hex>`, `msg_<hex>`.
 * Upstream-supplied ids contain no long hex run and survive verbatim.
 */
function normaliseId(id: string): string {
  return id.replace(/[0-9a-f]{16,}/g, "<generated>");
}

// -------------------------------------------------------------- narrowing ---

function asRecord(value: unknown, what: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`Expected ${what} to be an object, received ${JSON.stringify(value)}`);
  }
  return value as Record<string, unknown>;
}

function asArray(value: unknown, what: string): unknown[] {
  if (!Array.isArray(value)) {
    throw new Error(`Expected ${what} to be an array, received ${JSON.stringify(value)}`);
  }
  return value;
}

function asString(value: unknown, what: string): string {
  if (typeof value !== "string") {
    throw new Error(`Expected ${what} to be a string, received ${JSON.stringify(value)}`);
  }
  return value;
}

function asNumber(value: unknown, what: string): number {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw new Error(`Expected ${what} to be a number, received ${JSON.stringify(value)}`);
  }
  return value;
}

/** Text of an optional string field; anything else (absent, null) is empty. */
function asText(value: unknown): string {
  return typeof value === "string" ? value : "";
}

interface SseFrame {
  event?: string;
  json: Record<string, unknown>;
}

function sseFrames(body: string): SseFrame[] {
  return parseSseJson<Record<string, unknown>>(body).map((frame) => {
    const record: SseFrame = { json: frame.json };
    if (frame.event !== undefined) record.event = frame.event;
    return record;
  });
}

function readOpenAiToolCall(value: unknown): ToolCallView {
  const call = asRecord(value, "tool_call");
  const fn = asRecord(call["function"], "tool_call.function");
  return {
    id: asString(call["id"], "tool_call.id"),
    name: asString(fn["name"], "tool_call.function.name"),
    arguments: asString(fn["arguments"], "tool_call.function.arguments"),
  };
}

function readOpenAiToolCalls(value: unknown): ToolCallView[] {
  if (value === undefined || value === null) return [];
  return asArray(value, "tool_calls").map(readOpenAiToolCall);
}

/** The chunk id shared by every streamed chunk of one response. */
function streamChunkId(chunks: Array<Record<string, unknown>>): string {
  const ids = new Set(chunks.map((chunk) => asString(chunk["id"], "chunk.id")));
  expect(ids.size, "every streamed chunk must carry the same response id").toBe(1);
  return normaliseId([...ids][0] ?? "");
}

// ---------------------------------------------------------------- surfaces ---

interface SurfaceCase {
  name: string;
  url: string;
  payload: (stream: boolean) => Record<string, unknown>;
  /** Did the scripted turn produce reasoning / a tool call on this surface? */
  expectsReasoning: boolean;
  expectsToolCalls: boolean;
  /** The documented wire value for an upstream `tool_calls` finish reason. */
  expectedFinishReason: unknown;
  /** The documented usage projection of `USAGE` on this surface. */
  expectedUsage: unknown;
  buffered: (body: Record<string, unknown>) => CanonicalTurn;
  streamed: (body: string) => CanonicalTurn;
  /**
   * Optional turn override.
   *
   * The legacy surface cannot produce a tool call, and the orchestrator
   * downgrades `tool_calls` to `stop` when no bridged call exists, so the shared
   * script's `tool_calls` finish reason is unreachable there.
   */
  script?: (request: InternalRequest) => CompletionEvent[];
}

const CHAT_TOOL = {
  type: "function",
  function: {
    name: "lookup",
    description: "Look something up",
    parameters: { type: "object", properties: { q: { type: "string" } } },
  },
};

const RESPONSES_TOOL = {
  type: "function",
  name: "lookup",
  description: "Look something up",
  parameters: { type: "object", properties: { q: { type: "string" } } },
};

const ANTHROPIC_TOOL = {
  name: "lookup",
  description: "Look something up",
  input_schema: { type: "object", properties: { q: { type: "string" } } },
};

const CHAT: SurfaceCase = {
  name: "POST /v1/chat/completions",
  url: "/v1/chat/completions",
  expectsReasoning: true,
  expectsToolCalls: true,
  expectedFinishReason: "tool_calls",
  expectedUsage: {
    // `prompt_tokens` folds in the cache buckets (P4): the upstream's `input`
    // bucket is the non-cached part only, so 21 + 3 (cache read) + 1 (cache
    // write) is the whole prompt. `cached_tokens` stays the read subset.
    prompt_tokens: 25,
    completion_tokens: 13,
    total_tokens: 38,
    completion_tokens_details: { reasoning_tokens: 4 },
    prompt_tokens_details: { cached_tokens: 3 },
  },
  payload: (stream) => ({
    model: MODEL,
    messages: [{ role: "user", content: "Say hello." }],
    reasoning_effort: "high",
    tools: [CHAT_TOOL],
    tool_choice: "auto",
    stream,
    ...(stream ? { stream_options: { include_usage: true } } : {}),
  }),
  buffered: (body) => {
    const choice = asRecord(asArray(body["choices"], "choices")[0], "choices[0]");
    const message = asRecord(choice["message"], "choices[0].message");
    return {
      responseId: normaliseId(asString(body["id"], "id")),
      text: asText(message["content"]),
      reasoning: asText(message["reasoning_content"]),
      finishReason: choice["finish_reason"],
      usage: body["usage"],
      toolCalls: readOpenAiToolCalls(message["tool_calls"]),
    };
  },
  streamed: (body) => {
    const chunks = sseFrames(body).map((frame) => frame.json);

    let text = "";
    let reasoning = "";
    let finishReason: unknown = null;
    let usage: unknown;
    const toolCalls: ToolCallView[] = [];
    for (const chunk of chunks) {
      for (const value of asArray(chunk["choices"], "chunk.choices")) {
        const choice = asRecord(value, "chunk choice");
        const delta = asRecord(choice["delta"], "chunk delta");
        text += asText(delta["content"]);
        reasoning += asText(delta["reasoning_content"]);
        toolCalls.push(...readOpenAiToolCalls(delta["tool_calls"]));
        if (choice["finish_reason"] !== null && choice["finish_reason"] !== undefined) {
          finishReason = choice["finish_reason"];
        }
      }
      if (chunk["usage"] !== undefined) usage = chunk["usage"];
    }

    expect(parseSse(body).at(-1)?.data).toBe("[DONE]");
    return { responseId: streamChunkId(chunks), text, reasoning, finishReason, usage, toolCalls };
  },
};

function responsesTurn(body: Record<string, unknown>): CanonicalTurn {
  const output = asArray(body["output"], "output").map((item) => asRecord(item, "output item"));
  const reasoning = output
    .filter((item) => item["type"] === "reasoning")
    .map((item) =>
      asArray(item["summary"], "reasoning summary")
        .map((part) => asText(asRecord(part, "summary part")["text"]))
        .join(""),
    )
    .join("");
  const toolCalls = output
    .filter((item) => item["type"] === "function_call")
    .map((item) => ({
      id: asString(item["call_id"], "function_call.call_id"),
      name: asString(item["name"], "function_call.name"),
      arguments: asString(item["arguments"], "function_call.arguments"),
    }));

  return {
    responseId: normaliseId(asString(body["id"], "id")),
    text: asText(body["output_text"]),
    reasoning,
    finishReason: body["status"],
    usage: body["usage"],
    toolCalls,
    outputItems: output.map((item) => ({
      type: asString(item["type"], "item.type"),
      id: normaliseId(asString(item["id"], "item.id")),
      callId: typeof item["call_id"] === "string" ? item["call_id"] : null,
    })),
  };
}

const RESPONSES: SurfaceCase = {
  name: "POST /v1/responses",
  url: "/v1/responses",
  expectsReasoning: true,
  expectsToolCalls: true,
  expectedFinishReason: "completed",
  expectedUsage: {
    // Same cache-inclusive prompt accounting as the chat surface (P4).
    input_tokens: 25,
    output_tokens: 13,
    total_tokens: 38,
    input_tokens_details: { cached_tokens: 3 },
    output_tokens_details: { reasoning_tokens: 4 },
  },
  payload: (stream) => ({
    model: MODEL,
    input: "Say hello.",
    reasoning: { effort: "high" },
    tools: [RESPONSES_TOOL],
    stream,
  }),
  buffered: responsesTurn,
  streamed: (body) => {
    const frames = sseFrames(body);
    const terminal = frames.find((frame) =>
      ["response.completed", "response.incomplete", "response.failed"].includes(asString(frame.json["type"], "type")),
    );
    expect(terminal, "the stream must end with a terminal response event").toBeDefined();
    expect(terminal?.json["type"]).toBe("response.completed");
    const response = asRecord(terminal?.json["response"], "terminal response");

    // `response.created` opens the response and the terminal payload must report
    // the same id: the stream may not silently rename the turn at the end.
    const created = frames.find((frame) => frame.json["type"] === "response.created");
    expect(asRecord(created?.json["response"], "response.created.response")["id"]).toBe(response["id"]);

    // `response.output_item.done` announces the ids the terminal payload must
    // reuse, in the same order: that lifecycle parity is what O9 got wrong.
    const doneItems = frames
      .filter((frame) => frame.json["type"] === "response.output_item.done")
      .map((frame) => asRecord(frame.json["item"], "output_item.done item"));
    const outputItems = asArray(response["output"], "terminal output").map((item) => asRecord(item, "output item"));
    expect(doneItems.map((item) => item["id"])).toEqual(outputItems.map((item) => item["id"]));
    expect(doneItems.map((item) => item["type"])).toEqual(outputItems.map((item) => item["type"]));

    return responsesTurn(response);
  },
};

const COMPLETIONS: SurfaceCase = {
  name: "POST /v1/completions",
  url: "/v1/completions",
  script: (request) =>
    parityScript(request).map((event) =>
      event.kind === "tool_calls"
        ? ({ kind: "usage", usage: USAGE } as CompletionEvent)
        : event.kind === "end"
          ? { ...event, finishReason: "stop" }
          : event,
    ),
  // The legacy wire format has no reasoning or tool-call representation, so the
  // scripted turn is reduced to text and usage on both paths.
  expectsReasoning: false,
  expectsToolCalls: false,
  expectedFinishReason: "stop",
  expectedUsage: {
    // The legacy surface shares `openAiUsage()`, so the cache buckets are part
    // of `prompt_tokens` here too (P4).
    prompt_tokens: 25,
    completion_tokens: 13,
    total_tokens: 38,
    completion_tokens_details: { reasoning_tokens: 4 },
    prompt_tokens_details: { cached_tokens: 3 },
  },
  payload: (stream) => ({
    model: MODEL,
    prompt: "Say hello.",
    stream,
    ...(stream ? { stream_options: { include_usage: true } } : {}),
  }),
  buffered: (body) => {
    const choice = asRecord(asArray(body["choices"], "choices")[0], "choices[0]");
    return {
      responseId: normaliseId(asString(body["id"], "id")),
      text: asText(choice["text"]),
      reasoning: "",
      finishReason: choice["finish_reason"],
      usage: body["usage"],
      toolCalls: [],
    };
  },
  streamed: (body) => {
    const chunks = sseFrames(body).map((frame) => frame.json);

    let text = "";
    let finishReason: unknown = null;
    let usage: unknown;
    for (const chunk of chunks) {
      for (const value of asArray(chunk["choices"], "chunk.choices")) {
        const choice = asRecord(value, "chunk choice");
        text += asText(choice["text"]);
        if (choice["finish_reason"] !== null && choice["finish_reason"] !== undefined) {
          finishReason = choice["finish_reason"];
        }
      }
      if (chunk["usage"] !== undefined) usage = chunk["usage"];
    }

    expect(parseSse(body).at(-1)?.data).toBe("[DONE]");
    return { responseId: streamChunkId(chunks), text, reasoning: "", finishReason, usage, toolCalls: [] };
  },
};

/** Normalised view of one Anthropic content block, buffered or streamed. */
interface AnthropicBlock {
  type: string;
  text: string;
  thinking: string;
  signature: string;
  toolId: string;
  toolName: string;
  input: string;
}

function emptyAnthropicBlock(type: string): AnthropicBlock {
  return { type, text: "", thinking: "", signature: "", toolId: "", toolName: "", input: "" };
}

function anthropicTurn(
  id: string,
  stopReason: unknown,
  usage: unknown,
  blocks: AnthropicBlock[],
): CanonicalTurn {
  return {
    responseId: normaliseId(id),
    text: blocks.filter((block) => block.type === "text").map((block) => block.text).join(""),
    reasoning: blocks.filter((block) => block.type === "thinking").map((block) => block.thinking).join(""),
    finishReason: stopReason,
    usage,
    toolCalls: blocks
      .filter((block) => block.type === "tool_use")
      .map((block) => ({ id: block.toolId, name: block.toolName, arguments: block.input })),
    contentBlocks: blocks.map((block) => ({
      type: block.type,
      text: block.text,
      thinking: block.thinking,
      // The signature is derived from the gateway message id, which is random
      // per response (P11), so only its shape is comparable across two HTTP
      // requests. The streamed and buffered signatures of one turn are already
      // asserted equal inside `test/anthropic.test.ts`.
      signature: block.signature === "" ? "" : "<signature>",
      toolId: block.toolId,
      toolName: block.toolName,
      input: block.input,
    })),
  };
}

function anthropicBlockFromWire(value: unknown): AnthropicBlock {
  const block = asRecord(value, "content block");
  const type = asString(block["type"], "content block.type");
  const view = emptyAnthropicBlock(type);
  if (type === "thinking") {
    view.thinking = asText(block["thinking"]);
    view.signature = asText(block["signature"]);
  } else if (type === "text") {
    view.text = asText(block["text"]);
  } else if (type === "tool_use") {
    view.toolId = asString(block["id"], "tool_use.id");
    view.toolName = asString(block["name"], "tool_use.name");
    view.input = JSON.stringify(block["input"]);
  }
  return view;
}

const ANTHROPIC: SurfaceCase = {
  name: "POST /v1/messages",
  url: "/v1/messages",
  expectsReasoning: true,
  expectsToolCalls: true,
  expectedFinishReason: "tool_use",
  expectedUsage: {
    input_tokens: 21,
    output_tokens: 13,
    cache_creation_input_tokens: 1,
    cache_read_input_tokens: 3,
  },
  payload: (stream) => ({
    model: MODEL,
    max_tokens: 128,
    stream,
    thinking: { type: "enabled", budget_tokens: 2_048 },
    messages: [{ role: "user", content: "Say hello." }],
    tools: [ANTHROPIC_TOOL],
  }),
  buffered: (body) =>
    anthropicTurn(
      asString(body["id"], "id"),
      body["stop_reason"],
      body["usage"],
      asArray(body["content"], "content").map(anthropicBlockFromWire),
    ),
  streamed: (body) => {
    const frames = sseFrames(body);
    const blocks = new Map<number, AnthropicBlock>();
    let id = "";
    let stopReason: unknown = null;
    let usage: unknown;

    for (const frame of frames) {
      const json = frame.json;
      switch (json["type"]) {
        case "message_start": {
          const message = asRecord(json["message"], "message_start.message");
          id = asString(message["id"], "message_start.message.id");
          break;
        }
        case "content_block_start": {
          const index = asNumber(json["index"], "content_block_start.index");
          const block = asRecord(json["content_block"], "content_block_start.content_block");
          const view = emptyAnthropicBlock(asString(block["type"], "content_block.type"));
          view.toolId = asText(block["id"]);
          view.toolName = asText(block["name"]);
          blocks.set(index, view);
          break;
        }
        case "content_block_delta": {
          const index = asNumber(json["index"], "content_block_delta.index");
          const view = blocks.get(index);
          expect(view, `content_block_delta for index ${index} must follow its content_block_start`).toBeDefined();
          if (view === undefined) break;
          const delta = asRecord(json["delta"], "content_block_delta.delta");
          switch (delta["type"]) {
            case "thinking_delta":
              view.thinking += asText(delta["thinking"]);
              break;
            case "signature_delta":
              view.signature = asText(delta["signature"]);
              break;
            case "text_delta":
              view.text += asText(delta["text"]);
              break;
            case "input_json_delta":
              view.input += asText(delta["partial_json"]);
              break;
            default:
              break;
          }
          break;
        }
        case "message_delta": {
          const delta = asRecord(json["delta"], "message_delta.delta");
          stopReason = delta["stop_reason"];
          usage = json["usage"];
          break;
        }
        default:
          break;
      }
    }

    expect(frames.at(-1)?.json["type"]).toBe("message_stop");
    const ordered = [...blocks.entries()].sort(([left], [right]) => left - right);
    // Block indexes are contiguous from 0, exactly like the buffered `content[]`.
    expect(ordered.map(([index]) => index)).toEqual(ordered.map((_, position) => position));

    return anthropicTurn(
      id,
      stopReason,
      usage,
      ordered.map(([, block]) => block),
    );
  },
};

const SURFACE_CASES: SurfaceCase[] = [CHAT, RESPONSES, COMPLETIONS, ANTHROPIC];

describe.each(SURFACE_CASES)("streamed/buffered parity — $name", (surface) => {
  it("returns the same turn on both paths", async () => {
    const ctx = createTestContext({ script: surface.script ?? parityScript });
    const app = await buildServer(ctx);
    try {
      const buffered = await app.inject({
        method: "POST",
        url: surface.url,
        headers: AUTH,
        payload: surface.payload(false),
      });
      expect(buffered.statusCode, buffered.body).toBe(200);

      const streamed = await app.inject({
        method: "POST",
        url: surface.url,
        headers: AUTH,
        payload: surface.payload(true),
      });
      expect(streamed.statusCode, streamed.body).toBe(200);
      expect(streamed.headers["content-type"]).toContain("text/event-stream");

      const bufferedTurn = surface.buffered(buffered.json() as Record<string, unknown>);
      const streamedTurn = surface.streamed(streamed.body);

      // The comparison is only meaningful if the scripted turn actually
      // exercised every ingredient the surface can carry.
      expect(bufferedTurn.text).toBe("The answer is 42.");
      expect(bufferedTurn.finishReason).toBe(surface.expectedFinishReason);
      // Usage is compared against the documented projection, not just against
      // the other path, so two identically wrong paths cannot pass.
      expect(bufferedTurn.usage).toEqual(surface.expectedUsage);
      if (surface.expectsReasoning) expect(bufferedTurn.reasoning).toBe("Let me think.");
      if (surface.expectsToolCalls) {
        expect(bufferedTurn.toolCalls).toEqual([
          { id: TOOL_CALL_ID, name: "lookup", arguments: '{"q":"parity"}' },
        ]);
      }

      expect(streamedTurn).toEqual(bufferedTurn);
    } finally {
      await app.close();
    }
  });
});

// ------------------------------------------------------- consolidated text ---

/**
 * The turn a provider delivers without any `text_delta`: the whole answer
 * arrives in the step-scoped `text_end` event.
 *
 * `docs/ARCHITECTURE.md` §4.3 requires every surface — streamed and buffered —
 * to adopt a consolidated end event only when it is longer than what the deltas
 * produced. A surface that ignores it answers an empty 200, while the buffered
 * body of the very same request carries the answer (P-21).
 */
const TEXT_END_ONLY = "The whole answer arrived at once.";

function textEndScript(request: InternalRequest): CompletionEvent[] {
  return [
    {
      kind: "start",
      sessionId: UPSTREAM_SESSION_ID,
      messageId: UPSTREAM_MESSAGE_ID,
      model: request.model,
      agent: "build",
      reusedSession: false,
      reasoningEnabled: false,
    },
    { kind: "text_end", text: TEXT_END_ONLY, ordinal: 0, messageId: UPSTREAM_MESSAGE_ID },
    { kind: "usage", usage: USAGE },
    { kind: "end", finishReason: "stop", usage: USAGE, messageId: UPSTREAM_MESSAGE_ID },
  ];
}

describe.each(SURFACE_CASES)("consolidated text_end parity — $name", (surface) => {
  it("returns the buffered answer on the streamed path too", async () => {
    const ctx = createTestContext({ script: textEndScript });
    const app = await buildServer(ctx);
    try {
      const buffered = await app.inject({
        method: "POST",
        url: surface.url,
        headers: AUTH,
        payload: surface.payload(false),
      });
      expect(buffered.statusCode, buffered.body).toBe(200);

      const streamed = await app.inject({
        method: "POST",
        url: surface.url,
        headers: AUTH,
        payload: surface.payload(true),
      });
      expect(streamed.statusCode, streamed.body).toBe(200);
      expect(streamed.headers["content-type"]).toContain("text/event-stream");

      const bufferedTurn = surface.buffered(buffered.json() as Record<string, unknown>);
      const streamedTurn = surface.streamed(streamed.body);

      // The buffered path is the reference: the scripted turn has exactly one
      // place the answer can come from.
      expect(bufferedTurn.text).toBe(TEXT_END_ONLY);
      expect(streamedTurn.text).toBe(TEXT_END_ONLY);
      expect(streamedTurn).toEqual(bufferedTurn);
    } finally {
      await app.close();
    }
  });

  it("does not duplicate or reorder text the deltas already delivered", async () => {
    // A step that streamed its deltas and then reports the same text in
    // `text_end` must not emit it twice, and a *shorter* consolidated snapshot
    // (an intermediate step of a multi-step turn) must not truncate the answer.
    const script = (request: InternalRequest): CompletionEvent[] => [
      {
        kind: "start",
        sessionId: UPSTREAM_SESSION_ID,
        messageId: UPSTREAM_MESSAGE_ID,
        model: request.model,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "text_delta", text: "Hello ", ordinal: 0 },
      { kind: "text_delta", text: "world", ordinal: 0 },
      { kind: "text_end", text: "Hello world", ordinal: 0, messageId: UPSTREAM_MESSAGE_ID },
      { kind: "text_delta", text: " again", ordinal: 0 },
      { kind: "text_end", text: "Hello world", ordinal: 0, messageId: UPSTREAM_MESSAGE_ID },
      { kind: "usage", usage: USAGE },
      { kind: "end", finishReason: "stop", usage: USAGE, messageId: UPSTREAM_MESSAGE_ID },
    ];
    const ctx = createTestContext({ script });
    const app = await buildServer(ctx);
    try {
      const buffered = await app.inject({
        method: "POST",
        url: surface.url,
        headers: AUTH,
        payload: surface.payload(false),
      });
      expect(buffered.statusCode, buffered.body).toBe(200);
      const streamed = await app.inject({
        method: "POST",
        url: surface.url,
        headers: AUTH,
        payload: surface.payload(true),
      });
      expect(streamed.statusCode, streamed.body).toBe(200);

      const bufferedTurn = surface.buffered(buffered.json() as Record<string, unknown>);
      const streamedTurn = surface.streamed(streamed.body);

      expect(bufferedTurn.text).toBe("Hello world again");
      expect(streamedTurn.text).toBe("Hello world again");
      expect(streamedTurn).toEqual(bufferedTurn);
    } finally {
      await app.close();
    }
  });
});

// --------------------------------------- divergent consolidated text_end ---

/**
 * Result of running one scripted turn through `/v1/responses` both ways.
 *
 * The streamed side is projected the way a client sees it: the answer is what
 * the `response.output_text.delta` frames accumulate to, which must equal the
 * `response.output_text.done` frame and the terminal response's `output_text`
 * (`docs/ARCHITECTURE.md` §4.3: "a client that accumulates deltas and one that
 * reads the final payload always agree").
 */
async function runResponsesBothWays(script: (request: InternalRequest) => CompletionEvent[]): Promise<{
  bufferedText: string;
  accumulatedDeltas: string;
  doneText: string;
  finalText: string;
}> {
  const ctx = createTestContext({ script });
  const app = await buildServer(ctx);
  try {
    const buffered = await app.inject({
      method: "POST",
      url: RESPONSES.url,
      headers: AUTH,
      payload: RESPONSES.payload(false),
    });
    expect(buffered.statusCode, buffered.body).toBe(200);
    const streamed = await app.inject({
      method: "POST",
      url: RESPONSES.url,
      headers: AUTH,
      payload: RESPONSES.payload(true),
    });
    expect(streamed.statusCode, streamed.body).toBe(200);
    expect(streamed.headers["content-type"]).toContain("text/event-stream");

    const frames = sseFrames(streamed.body);
    const accumulatedDeltas = frames
      .filter((frame) => frame.json["type"] === "response.output_text.delta")
      .map((frame) => asText(frame.json["delta"]))
      .join("");
    const done = frames.find((frame) => frame.json["type"] === "response.output_text.done");
    const terminal = frames.find((frame) =>
      ["response.completed", "response.incomplete", "response.failed"].includes(asString(frame.json["type"], "type")),
    );
    expect(terminal, "the stream must end with a terminal response event").toBeDefined();
    expect(terminal?.json["type"]).toBe("response.completed");
    const final = asRecord(terminal?.json["response"], "terminal response");

    return {
      bufferedText: asText((buffered.json() as Record<string, unknown>)["output_text"]),
      accumulatedDeltas,
      doneText: asText(done?.json["text"]),
      finalText: asText(final["output_text"]),
    };
  } finally {
    await app.close();
  }
}

/**
 * A provider snapshot that is longer than the deltas but is *not* an extension of
 * them.
 *
 * `collectCompletion()` adopts the longer snapshot, so the buffered body is
 * `"x!! more"`. The delta channel has already delivered `"!x!!"`, so the streamed
 * surface used to emit only the unseen suffix `"more"` and then *replace* its
 * accumulation with the snapshot: a client summing
 * `response.output_text.delta` rendered `"!x!!more"` while
 * `response.output_text.done` said `"x!! more"`. The adapter now appends the
 * suffix, so the delta accumulation and the final payload stay identical.
 *
 * The buffered body cannot be made to match for this shape: the four deltas are
 * already on the wire, so no later frame can turn `"!x!!"` into `"x!! more"`. The
 * invariant that matters — and that the surface violated — is inside the stream.
 * The extension case below is the shape the orchestrator really emits, and there
 * the buffered body, the deltas and the final payload all agree.
 */
const DIVERGENT_DELTAS = ["!", "x", "!", "!"];
const DIVERGENT_SNAPSHOT = "x!! more";

function divergentTextEndScript(request: InternalRequest): CompletionEvent[] {
  return [
    {
      kind: "start",
      sessionId: UPSTREAM_SESSION_ID,
      messageId: UPSTREAM_MESSAGE_ID,
      model: request.model,
      agent: "build",
      reusedSession: false,
      reasoningEnabled: false,
    },
    ...DIVERGENT_DELTAS.map((text): CompletionEvent => ({ kind: "text_delta", text, ordinal: 0 })),
    { kind: "text_end", text: DIVERGENT_SNAPSHOT, ordinal: 0, messageId: UPSTREAM_MESSAGE_ID },
    { kind: "usage", usage: USAGE },
    { kind: "end", finishReason: "stop", usage: USAGE, messageId: UPSTREAM_MESSAGE_ID },
  ];
}

describe("divergent consolidated text_end on /v1/responses", () => {
  it("keeps the accumulated deltas equal to its own final output_text", async () => {
    const turn = await runResponsesBothWays(divergentTextEndScript);

    // The buffered path adopts the longer snapshot (`collectCompletion`'s rule).
    expect(turn.bufferedText).toBe(DIVERGENT_SNAPSHOT);
    // The streamed final payload is now the text its own delta channel produced.
    expect(turn.accumulatedDeltas).toBe("!x!!more");
    expect(turn.finalText).toBe(turn.accumulatedDeltas);
    expect(turn.doneText).toBe(turn.accumulatedDeltas);
  });

  it("leaves the buffered body, the deltas and the final payload equal when the snapshot extends them", async () => {
    // The shape the orchestrator emits: a step snapshot carrying the turn's text
    // so far, i.e. the deltas plus an unseen suffix.
    const script = (request: InternalRequest): CompletionEvent[] => [
      {
        kind: "start",
        sessionId: UPSTREAM_SESSION_ID,
        messageId: UPSTREAM_MESSAGE_ID,
        model: request.model,
        agent: "build",
        reusedSession: false,
        reasoningEnabled: false,
      },
      { kind: "text_delta", text: "Hello", ordinal: 0 },
      { kind: "text_end", text: "Hello, the whole answer!", ordinal: 0, messageId: UPSTREAM_MESSAGE_ID },
      { kind: "usage", usage: USAGE },
      { kind: "end", finishReason: "stop", usage: USAGE, messageId: UPSTREAM_MESSAGE_ID },
    ];
    const turn = await runResponsesBothWays(script);

    expect(turn.bufferedText).toBe("Hello, the whole answer!");
    expect(turn.accumulatedDeltas).toBe(turn.bufferedText);
    expect(turn.finalText).toBe(turn.bufferedText);
    expect(turn.doneText).toBe(turn.bufferedText);
  });
});