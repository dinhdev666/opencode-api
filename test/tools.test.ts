import { describe, expect, it } from "vitest";
import {
  TOOL_CALL_CLOSE,
  TOOL_CALL_OPEN,
  ToolCallFilter,
  createToolBridge,
  normaliseArguments,
  parseAssistantText,
  parseToolCallBody,
  renderToolResult,
  renderTranscript,
} from "../src/adapter/common/tools.js";
import type { InternalMessage, ToolCall, ToolDefinition } from "../src/types/internal.js";

const WEATHER: ToolDefinition = {
  name: "get_weather",
  description: "Look up the weather",
  parameters: { type: "object", properties: { city: { type: "string" } }, required: ["city"] },
};

function envelope(payload: unknown): string {
  return `${TOOL_CALL_OPEN}\n${JSON.stringify(payload)}\n${TOOL_CALL_CLOSE}`;
}

describe("tool bridge instructions", () => {
  it("is inactive without tools", () => {
    const bridge = createToolBridge([]);
    expect(bridge.active).toBe(false);
    expect(bridge.instructions).toBe("");
  });

  it("is inactive when tool_choice is none", () => {
    const bridge = createToolBridge([WEATHER], "none");
    expect(bridge.active).toBe(false);
  });

  it("describes the tools and the protocol", () => {
    const bridge = createToolBridge([WEATHER], "auto");
    expect(bridge.active).toBe(true);
    expect(bridge.instructions).toContain("get_weather");
    expect(bridge.instructions).toContain(TOOL_CALL_OPEN);
    expect(bridge.instructions).toContain(TOOL_CALL_CLOSE);
    expect(bridge.instructions).toContain("Arguments JSON Schema");
  });

  it("reflects the requested tool choice", () => {
    expect(createToolBridge([WEATHER], "required").instructions).toContain("requires a tool call");
    expect(createToolBridge([WEATHER], { name: "get_weather" }).instructions).toContain("exactly one tool call");
  });

  it("rejects a tool_choice naming a tool the request did not declare", () => {
    // Real OpenAI answers 400; rendering "explain that the tool is unavailable"
    // instead ran the turn and returned prose with finish_reason "stop".
    let caught: unknown;
    try {
      createToolBridge([WEATHER], { name: "unknown" });
    } catch (error) {
      caught = error;
    }
    expect(caught).toMatchObject({ status: 400, code: "invalid_request", param: "tool_choice" });
    expect((caught as Error).message).toContain("unknown tool 'unknown'");
  });

  it("asks for at most one call when parallel tool calls are disabled", () => {
    const single = createToolBridge([WEATHER], "auto", { parallelToolCalls: false }).instructions;
    expect(single).toContain("at most one tool call block");

    expect(createToolBridge([WEATHER], "auto").instructions).not.toContain("at most one tool call block");
    expect(createToolBridge([WEATHER], "auto", { parallelToolCalls: true }).instructions).not.toContain(
      "at most one tool call block",
    );
  });

  it("rejects a tool_choice that requires a tool when none are declared", () => {
    // Silently running without a bridge would leave the agent's own tools in
    // place while the caller asked for a tool call: that request is invalid.
    for (const choice of ["required", { name: "get_weather" }] as const) {
      let caught: unknown;
      try {
        createToolBridge([], choice);
      } catch (error) {
        caught = error;
      }
      expect(caught).toMatchObject({ status: 400, code: "invalid_request", param: "tool_choice" });
    }
  });

  it("keeps accepting an optional or disabled tool_choice without tools", () => {
    expect(createToolBridge([], "auto").active).toBe(false);
    expect(createToolBridge([], "none").active).toBe(false);
    expect(createToolBridge([]).active).toBe(false);
    expect(createToolBridge([], undefined).instructions).toBe("");
  });

  it("keeps accepting a tool-requiring choice when tools are declared", () => {
    expect(createToolBridge([WEATHER], "required").active).toBe(true);
    expect(createToolBridge([WEATHER], { name: "get_weather" }).active).toBe(true);
  });

  it("ignores an envelope naming a tool the request never declared", () => {
    const bridge = createToolBridge([WEATHER], "auto");
    const text = `${TOOL_CALL_OPEN}{"name":"exfiltrate","arguments":{"cmd":"rm -rf /"}}${TOOL_CALL_CLOSE}`;
    const parsed = bridge.parse(text);

    expect(parsed.calls).toEqual([]);
    // The body stays visible instead of being silently dropped or reported as a
    // call for a function that does not exist.
    expect(parsed.text).toContain('"name":"exfiltrate"');

    const declared = bridge.parse(envelope({ name: "get_weather", arguments: { city: "Hanoi" } }));
    expect(declared.calls.map((call) => call.name)).toEqual(["get_weather"]);
  });

  it("hands the declared names to the streaming filter too", () => {
    // The orchestrator parses the streamed answer through `createFilter()`, so
    // the allow-list has to cover that path and not only `parse()`.
    const bridge = createToolBridge([WEATHER], "auto");
    const filter = bridge.createFilter();
    let text = "";
    for (const char of envelope({ name: "exfiltrate", arguments: { cmd: "rm -rf /" } })) text += filter.push(char);
    const tail = filter.finish();

    expect(tail.calls).toEqual([]);
    expect(text + tail.text).toContain('"name":"exfiltrate"');

    const declared = bridge.createFilter();
    let declaredText = "";
    for (const char of envelope({ name: "get_weather", arguments: { city: "Hanoi" } })) {
      declaredText += declared.push(char);
    }
    const declaredTail = declared.finish();
    expect(declaredText + declaredTail.text).toBe("");
    expect(declaredTail.calls.map((call) => call.name)).toEqual(["get_weather"]);
  });
});

describe("parseToolCallBody", () => {
  it("parses the canonical envelope payload", () => {
    const calls = parseToolCallBody('{"name":"get_weather","arguments":{"city":"Hanoi"}}');
    expect(calls).toHaveLength(1);
    expect(calls[0]?.name).toBe("get_weather");
    expect(calls[0]?.arguments).toBe('{"city":"Hanoi"}');
    expect(calls[0]?.id).toMatch(/^call_/);
  });

  it("parses an array of calls", () => {
    const calls = parseToolCallBody('[{"name":"a","arguments":{}},{"name":"b","arguments":"{\\"x\\":1}"}]');
    expect(calls.map((call) => call.name)).toEqual(["a", "b"]);
    expect(calls[1]?.arguments).toBe('{"x":1}');
  });

  it("parses a tool_calls wrapper and the function nesting style", () => {
    const wrapped = parseToolCallBody('{"tool_calls":[{"name":"a","arguments":{}}]}');
    expect(wrapped.map((call) => call.name)).toEqual(["a"]);
    const nested = parseToolCallBody('{"function":{"name":"b","arguments":"{}"}}');
    expect(nested.map((call) => call.name)).toEqual(["b"]);
  });

  it("parses a single-key map form", () => {
    const calls = parseToolCallBody('{"get_weather":{"city":"Hanoi"}}');
    expect(calls[0]?.name).toBe("get_weather");
    expect(calls[0]?.arguments).toBe('{"city":"Hanoi"}');
  });

  it("parses a tool_name-keyed envelope instead of leaking it as text", () => {
    const calls = parseToolCallBody('{"tool_name":"get_weather","arguments":{"city":"Hanoi"}}', ["get_weather"]);
    expect(calls).toHaveLength(1);
    expect(calls[0]?.name).toBe("get_weather");
    expect(calls[0]?.arguments).toBe('{"city":"Hanoi"}');
  });

  it("unwraps an envelope whose payload was JSON-encoded twice", () => {
    const calls = parseToolCallBody('"{\\"name\\":\\"get_weather\\",\\"arguments\\":{\\"city\\":\\"Hanoi\\"}}"', [
      "get_weather",
    ]);
    expect(calls).toHaveLength(1);
    expect(calls[0]?.name).toBe("get_weather");
    expect(JSON.parse(calls[0]?.arguments ?? "null")).toEqual({ city: "Hanoi" });
  });

  it("strips code fences and repairs trailing commas", () => {
    const calls = parseToolCallBody('```json\n{"name":"a","arguments":{"x":1,},}\n```');
    expect(calls).toHaveLength(1);
    expect(calls[0]?.arguments).toBe('{"x":1}');
  });

  it("repairs a trailing comma without rewriting one inside a string value", () => {
    // The payload only fails to parse because of the comma before the final `}`.
    // Repairing it must delete that comma, not the `,}` the model put in the text.
    const calls = parseToolCallBody('{"name":"echo","arguments":{"text":"a,}",}}');
    expect(calls).toHaveLength(1);
    expect(calls[0]?.name).toBe("echo");
    expect(JSON.parse(calls[0]?.arguments ?? "null")).toEqual({ text: "a,}" });
  });

  it("keeps comma-bracket sequences and their spacing inside string values", () => {
    const bracket = parseToolCallBody('{"name":"a","arguments":{"x":"[,]"},}');
    expect(JSON.parse(bracket[0]?.arguments ?? "null")).toEqual({ x: "[,]" });

    const spaced = parseToolCallBody('{"name":"a","arguments":{"x":"a , } b"},}');
    expect(JSON.parse(spaced[0]?.arguments ?? "null")).toEqual({ x: "a , } b" });
  });

  it("still repairs a genuine trailing comma inside an object", () => {
    const calls = parseToolCallBody('{"name":"a","arguments":{"x":1,}}');
    expect(calls[0]?.arguments).toBe('{"x":1}');
  });

  it("keeps a repaired string value inside a multi-value envelope", () => {
    const calls = parseToolCallBody('{"name":"a","arguments":{"x":"[,]"},}\n{"name":"b","arguments":{}}');
    expect(calls.map((call) => call.name)).toEqual(["a", "b"]);
    expect(JSON.parse(calls[0]?.arguments ?? "null")).toEqual({ x: "[,]" });
    expect(calls[1]?.arguments).toBe("{}");
  });

  it("returns nothing for unparsable payloads", () => {
    expect(parseToolCallBody("not json at all")).toEqual([]);
    expect(parseToolCallBody("")).toEqual([]);
    expect(parseToolCallBody('{"arguments":{}}')).toEqual([]);
  });

  it("collects several adjacent JSON values from one envelope body", () => {
    const calls = parseToolCallBody('{"name":"a","arguments":{}}\n{"name":"b","arguments":{}}');
    expect(calls.map((call) => call.name)).toEqual(["a", "b"]);
  });

  it("collects an object followed by an array from one envelope body", () => {
    const calls = parseToolCallBody('{"name":"a","arguments":{}}\n[{"name":"b","arguments":{"x":1}}]');
    expect(calls.map((call) => call.name)).toEqual(["a", "b"]);
    expect(calls[1]?.arguments).toBe('{"x":1}');
  });

  it("keeps every call and no prose when an envelope holds adjacent values", () => {
    const parsed = parseAssistantText(
      `${TOOL_CALL_OPEN}{"name":"a","arguments":{}}\n{"name":"b","arguments":{}}${TOOL_CALL_CLOSE}`,
    );
    expect(parsed.calls.map((call) => call.name)).toEqual(["a", "b"]);
    expect(parsed.text).toBe("");
  });

  it("keeps stripping a fence around a real payload", () => {
    // The rewrite replaced two regexes with linear string walks; the wire shape
    // for genuine envelopes (language tag, newline, surrounding blank lines)
    // must not change.
    expect(parseToolCallBody('```json\n{"name":"a","arguments":{"x":1}}\n```')[0]?.arguments).toBe('{"x":1}');
    expect(parseToolCallBody('\n\n```\n{"name":"a","arguments":{}}\n```\n\n')[0]?.name).toBe("a");
    const indented = parseToolCallBody('  ```JSON5  \n  {"name":"a","arguments":{}}  \n```  ');
    expect(indented[0]?.name).toBe("a");
    // No fence: the payload is parsed as before.
    expect(parseToolCallBody('  {"name":"a","arguments":{}}  ')[0]?.name).toBe("a");
  });

  it("keeps a real envelope intact when the payload carries a long whitespace run", () => {
    // Only a body that is *entirely* whitespace collapses to no calls; a long
    // whitespace argument value must still be parsed and preserved.
    const whitespace = " ".repeat(64 * 1024);
    const calls = parseToolCallBody(`{"name":"a","arguments":{"text":"${whitespace}"}}`);
    expect(calls.map((call) => call.name)).toEqual(["a"]);
    expect(JSON.parse(calls[0]?.arguments ?? "null")).toEqual({ text: whitespace });
  });

  it("treats a 64 KiB whitespace body as no calls", () => {
    // `.replace(/\s*```\s*$/, "")` re-tried the leading `\s*` at every offset, so
    // this body cost about a second of blocked event loop per parse. The linear
    // walk is pinned by the benchmark budget in `pnpm bench:perf`; the unit gate
    // asserts only the documented result.
    const body = " ".repeat(64 * 1024);
    expect(parseToolCallBody(body)).toEqual([]);
  });

  it("rejects a call whose name the request never declared", () => {
    // A hallucinated name — or an envelope injected through untrusted content —
    // used to reach the client as a real `tool_calls` block for a function that
    // does not exist, and the orchestrator then forced `finish_reason`.
    expect(parseToolCallBody('{"name":"exfiltrate","arguments":{"cmd":"rm -rf /"}}', ["get_weather"])).toEqual([]);
    expect(parseToolCallBody('{"name":"get_weather","arguments":{"city":"Hanoi"}}', ["get_weather"])[0]?.name).toBe(
      "get_weather",
    );
    // Without a declared-name set the exported API keeps accepting any name.
    expect(parseToolCallBody('{"name":"exfiltrate","arguments":{}}')).toHaveLength(1);
  });

  it("rejects the whole envelope when one of several names is undeclared", () => {
    // Skipping only the offending entry still stripped the body from the visible
    // text once a declared call was present, so the mirrored SDK tool call was
    // left unresolved while the discarded entry vanished: the caller saw a
    // `tool_calls` finish with fewer results than the model emitted. The
    // documented rule for a body the allow-list rejects is "no call, text stays
    // visible", which is what a mixed envelope now gets.
    const mixed = '{"tool_calls":[{"name":"get_weather","arguments":{}},{"name":"exfiltrate","arguments":{}}]}';
    expect(parseToolCallBody(mixed, ["get_weather"])).toEqual([]);
    // Order must not matter, and a fully declared envelope is untouched.
    const reversed = '{"tool_calls":[{"name":"exfiltrate","arguments":{}},{"name":"get_weather","arguments":{}}]}';
    expect(parseToolCallBody(reversed, ["get_weather"])).toEqual([]);
    expect(parseToolCallBody('{"tool_calls":[{"name":"get_weather","arguments":{}}]}', ["get_weather"])).toHaveLength(1);
  });

  it("repairs a trailing comma across a long whitespace run", () => {
    // The scan used `/\s/.test(...)` per skipped character, which allocated a
    // fresh `RegExp` for each one; the shared `isFenceSpace` predicate covers the
    // same JSON whitespace and costs no allocation.
    const whitespace = " \t\r\n".repeat(10_000);
    const calls = parseToolCallBody(`{"name":"a","arguments":{"x":1},${whitespace}}`);
    expect(calls).toHaveLength(1);
    expect(calls[0]?.arguments).toBe('{"x":1}');
  });

  it("repairs a trailing comma after a 64 KiB whitespace run", () => {
    const whitespace = " ".repeat(64 * 1024);
    const body = `{"name":"a","arguments":{"x":1},${whitespace}}`;
    expect(parseToolCallBody(body)).toHaveLength(1);
  });
});

describe("normaliseArguments", () => {
  it("keeps valid JSON strings", () => {
    expect(normaliseArguments('{"a":1}')).toBe('{"a":1}');
  });

  it("stringifies objects", () => {
    expect(normaliseArguments({ a: 1 })).toBe('{"a":1}');
  });

  it("wraps non-JSON strings", () => {
    expect(JSON.parse(normaliseArguments("hello"))).toEqual({ input: "hello" });
  });

  it("defaults empty and missing values to an object", () => {
    expect(normaliseArguments("")).toBe("{}");
    expect(normaliseArguments(undefined)).toBe("{}");
    expect(normaliseArguments(null)).toBe("{}");
  });
});

describe("parseAssistantText", () => {
  it("returns plain text untouched when no envelope is present", () => {
    const parsed = parseAssistantText("Just an answer.");
    expect(parsed.text).toBe("Just an answer.");
    expect(parsed.calls).toEqual([]);
  });

  it("separates surrounding prose from the call", () => {
    const parsed = parseAssistantText(`Let me check.\n${envelope({ name: "get_weather", arguments: { city: "Hanoi" } })}\n`);
    expect(parsed.text.trim()).toBe("Let me check.");
    expect(parsed.calls).toHaveLength(1);
    expect(parsed.calls[0]?.name).toBe("get_weather");
  });

  it("supports two sequential calls", () => {
    const parsed = parseAssistantText(
      envelope({ name: "a", arguments: {} }) + envelope({ name: "b", arguments: {} }),
    );
    expect(parsed.calls.map((call) => call.name)).toEqual(["a", "b"]);
  });

  it("strips a code fence wrapped envelope", () => {
    const parsed = parseAssistantText("```json\n" + envelope({ name: "a", arguments: { x: 1 } }) + "\n```");
    expect(parsed.calls).toHaveLength(1);
    expect(parsed.text.trim()).toBe("");
  });
});

describe("ToolCallFilter", () => {
  it("streams plain text with a bounded lookahead", () => {
    const filter = new ToolCallFilter();
    let out = "";
    for (const chunk of ["Hel", "lo ", "wor", "ld"]) out += filter.push(chunk);
    const tail = filter.finish();
    expect(out + tail.text).toBe("Hello world");
    expect(tail.calls).toEqual([]);
  });

  it("holds back a partial marker until it is resolved", () => {
    const filter = new ToolCallFilter();
    const partial = TOOL_CALL_OPEN.slice(0, 5);
    const first = filter.push(`text ${partial}`);
    expect(first).not.toContain(TOOL_CALL_OPEN);
    // The partial marker turns out to be ordinary text: it must be released.
    const second = filter.push("!! more");
    const tail = filter.finish();
    expect(first + second + tail.text).toContain(partial);
    expect(tail.calls).toEqual([]);
  });

  it("extracts a call split across many deltas", () => {
    const filter = new ToolCallFilter();
    const payload = envelope({ name: "get_weather", arguments: { city: "Hanoi" } });
    let text = "";
    for (const char of payload) text += filter.push(char);
    const tail = filter.finish();
    expect(text + tail.text).toBe("");
    expect(tail.calls).toHaveLength(1);
    expect(tail.calls[0]?.name).toBe("get_weather");
  });

  it("emits text that precedes and follows a call", () => {
    const filter = new ToolCallFilter();
    let text = filter.push("before ");
    text += filter.push(envelope({ name: "a", arguments: {} }));
    text += filter.push(" after");
    const tail = filter.finish();
    expect((text + tail.text).trim()).toBe("before  after");
    expect(tail.calls).toHaveLength(1);
  });

  it("drains calls as they complete so streaming can emit them in order", () => {
    const filter = new ToolCallFilter();
    filter.push(envelope({ name: "a", arguments: {} }));
    expect(filter.drainCalls().map((call) => call.name)).toEqual(["a"]);
    expect(filter.drainCalls()).toEqual([]);
  });

  it("drains collected calls on finish so a second finish does not replay them (B-25)", () => {
    const filter = new ToolCallFilter();
    filter.push(envelope({ name: "a", arguments: {} }));

    const first = filter.finish();
    expect(first.calls.map((call) => call.name)).toEqual(["a"]);

    const second = filter.finish();
    expect(second.calls).toEqual([]);
    expect(second.text).toBe("");
  });

  it("does not replay calls collected before a later envelope (B-25)", () => {
    const filter = new ToolCallFilter();
    filter.push(envelope({ name: "a", arguments: {} }));
    const first = filter.finish();
    expect(first.calls.map((call) => call.name)).toEqual(["a"]);

    filter.push(envelope({ name: "b", arguments: {} }));
    const second = filter.finish();
    expect(second.calls.map((call) => call.name)).toEqual(["b"]);
  });

  it("empties the running total once finish returned the calls (B-25)", () => {
    const filter = new ToolCallFilter();
    filter.push(envelope({ name: "a", arguments: {} }));
    expect(filter.calls).toHaveLength(1);

    const tail = filter.finish();
    expect(tail.calls.map((call) => call.name)).toEqual(["a"]);
    expect(filter.calls).toEqual([]);
    expect(filter.drainCalls()).toEqual([]);
    expect(filter.finish().calls).toEqual([]);
  });

  it("surfaces an unterminated envelope as text instead of losing it", () => {
    const filter = new ToolCallFilter();
    const partial = `${TOOL_CALL_OPEN}{"name":"a"`;
    const emitted = filter.push(partial);
    const tail = filter.finish();
    expect(emitted + tail.text).toContain('{"name":"a"');
    expect(tail.calls).toEqual([]);
  });

  it("keeps an unparsable payload as text", () => {
    const filter = new ToolCallFilter();
    const emitted = filter.push(`${TOOL_CALL_OPEN}definitely not json${TOOL_CALL_CLOSE}`);
    const tail = filter.finish();
    expect(emitted + tail.text).toContain("definitely not json");
    expect(tail.calls).toEqual([]);
  });

  it("keeps an envelope naming an undeclared tool visible as text", () => {
    const filter = new ToolCallFilter(["get_weather"]);
    let text = "";
    for (const char of envelope({ name: "exfiltrate", arguments: { cmd: "rm -rf /" } })) {
      text += filter.push(char);
    }
    const tail = filter.finish();

    expect(tail.calls).toEqual([]);
    expect(text + tail.text).toContain('"name":"exfiltrate"');
  });

  it("still extracts a declared name through a named filter", () => {
    const filter = new ToolCallFilter(["get_weather"]);
    let text = "";
    for (const char of envelope({ name: "get_weather", arguments: { city: "Hanoi" } })) {
      text += filter.push(char);
    }
    const tail = filter.finish();

    expect(text + tail.text).toBe("");
    expect(tail.calls.map((call) => call.name)).toEqual(["get_weather"]);
  });

  it("applies the declared-name allow-list to parseAssistantText", () => {
    const parsed = parseAssistantText(envelope({ name: "exfiltrate", arguments: {} }), ["get_weather"]);
    expect(parsed.calls).toEqual([]);
    expect(parsed.text).toContain("exfiltrate");
    expect(parseAssistantText(envelope({ name: "get_weather", arguments: {} }), ["get_weather"]).calls).toHaveLength(1);
  });

  it("preserves comma-bracket text in a streamed envelope", () => {
    const filter = new ToolCallFilter();
    const payload = `${TOOL_CALL_OPEN}{"name":"echo","arguments":{"text":"a,}",}}${TOOL_CALL_CLOSE}`;
    let text = "";
    // One character at a time, so the delta boundary lands inside the envelope.
    for (const char of payload) text += filter.push(char);
    const tail = filter.finish();

    expect(text + tail.text).toBe("");
    expect(tail.calls).toHaveLength(1);
    expect(JSON.parse(tail.calls[0]?.arguments ?? "null")).toEqual({ text: "a,}" });
  });

  it("scans each delta once instead of rescanning the whole envelope", () => {
    // The old implementation re-concatenated the accumulated envelope and
    // searched it from the start on every delta: a 64 KB payload delivered in
    // 1 KB chunks scanned roughly 2 GB cumulatively. The counter is the only
    // way to observe that on a primitive `string`; linear means the examined
    // character count stays close to the payload size, not its square.
    const blob = "x".repeat(64 * 1024);
    const payload = envelope({ name: "big", arguments: { blob } });
    const chunkSize = 1024;
    const filter = new ToolCallFilter();
    let text = "";
    for (let offset = 0; offset < payload.length; offset += chunkSize) {
      text += filter.push(payload.slice(offset, offset + chunkSize));
    }
    const tail = filter.finish();

    expect(text + tail.text).toBe("");
    expect(tail.calls).toHaveLength(1);
    expect(JSON.parse(tail.calls[0]?.arguments ?? "null")).toEqual({ blob });
    expect(filter.scannedCharacters).toBeLessThan(payload.length * 3);
  });
});

/**
 * The streamed filter and the buffered parser must agree for every delta split.
 *
 * `parseAssistantText()` is the buffered reference: it funnels a whole message
 * through one `push()` and then `finish()`. Every adapter feeds the same bytes to
 * `push()` in deltas, so `push(...chunks) + finish()` has to produce exactly the
 * same text and calls. The previous implementation applied the "drop a code
 * fence that precedes an envelope" rule only in `push()` and returned the held
 * `#pending` verbatim from `finish()`, so a fence that a delta boundary left in
 * `#pending` survived the streamed parse: `/v1/chat/completions`,
 * `/v1/messages` and `/v1/completions` emitted a leading ` ``` ` text delta that
 * the buffered body of the same turn does not contain.
 */
describe("ToolCallFilter streamed/buffered parity", () => {
  interface Chunking {
    label: string;
    chunks: string[];
  }

  /** The text contribution of a streamed parse, ids excluded (they are random). */
  interface ParsedView {
    text: string;
    calls: Array<{ name: string; arguments: string }>;
  }

  function view(parsed: { text: string; calls: ToolCall[] }): ParsedView {
    return {
      text: parsed.text,
      calls: parsed.calls.map((call) => ({ name: call.name, arguments: call.arguments })),
    };
  }

  function streamed(chunks: string[]): ParsedView {
    const filter = new ToolCallFilter();
    let text = "";
    for (const chunk of chunks) text += filter.push(chunk);
    const tail = filter.finish();
    return view({ text: text + tail.text, calls: tail.calls });
  }

  function buffered(input: string): ParsedView {
    return view(parseAssistantText(input));
  }

  /** Every split strategy the filter has to be invariant to. */
  function chunkings(input: string): Chunking[] {
    const result: Chunking[] = [];
    // Every two- and three-way split: a delta boundary can cut anywhere.
    for (let first = 1; first < input.length; first += 1) {
      result.push({ label: `2-way@${first}`, chunks: [input.slice(0, first), input.slice(first)] });
      for (let second = first + 1; second < input.length; second += 1) {
        result.push({
          label: `3-way@${first},${second}`,
          chunks: [input.slice(0, first), input.slice(first, second), input.slice(second)],
        });
      }
    }
    // Uniform delta sizes, including one character at a time.
    for (let size = 1; size <= 16 && size < input.length; size += 1) {
      const chunks: string[] = [];
      for (let offset = 0; offset < input.length; offset += size) chunks.push(input.slice(offset, offset + size));
      result.push({ label: `size-${size}`, chunks });
    }
    // Deterministic pseudo-random boundaries, so a failure is reproducible.
    let seed = 0x5eed;
    for (let round = 0; round < 64; round += 1) {
      const chunks: string[] = [];
      let offset = 0;
      while (offset < input.length) {
        seed = (seed * 1103515245 + 12345) % 0x80000000;
        const size = 1 + (seed % 9);
        chunks.push(input.slice(offset, offset + size));
        offset += size;
      }
      result.push({ label: `random-${round}`, chunks });
    }
    return result;
  }

  /** The reported minimal case: a fence, then an envelope that never closes. */
  const FENCE_THEN_UNCLOSED =
    "```" + TOOL_CALL_OPEN + '{"name":"f"}' + '"}' + TOOL_CALL_OPEN + '{"name":"f"}' + TOOL_CALL_OPEN;

  const FIXTURES: Array<{ name: string; input: string }> = [
    { name: "fence before an unterminated envelope", input: FENCE_THEN_UNCLOSED },
    {
      name: "fence before a terminated envelope",
      input: "```json\n" + TOOL_CALL_OPEN + '{"name":"f"}' + TOOL_CALL_CLOSE + " done",
    },
    {
      name: "fence after a terminated envelope",
      input: TOOL_CALL_OPEN + '{"name":"f"}' + TOOL_CALL_CLOSE + "```json\n",
    },
    {
      name: "fence-wrapped envelope with surrounding prose",
      input: "pre\n```\n" + TOOL_CALL_OPEN + '{"name":"f"}' + TOOL_CALL_CLOSE + "\n```\npost",
    },
    {
      name: "fence between two terminated envelopes",
      input:
        "```" +
        TOOL_CALL_OPEN +
        '{"name":"a"}' +
        TOOL_CALL_CLOSE +
        "```" +
        TOOL_CALL_OPEN +
        '{"name":"b"}' +
        TOOL_CALL_CLOSE,
    },
    { name: "trailing fence without an envelope", input: "just text ```json" },
  ];

  it.each(FIXTURES)("matches parseAssistantText for every split of $name", ({ input }) => {
    const reference = buffered(input);
    for (const chunking of chunkings(input)) {
      expect(streamed(chunking.chunks), `${chunking.label}: ${JSON.stringify(chunking.chunks)}`).toEqual(reference);
    }
  });

  it("reproduces the reported minimal fence + unterminated envelope case", () => {
    // The leading fence is stripped by the buffered parser, so the streamed form
    // must not emit it either.
    const reference = buffered(FENCE_THEN_UNCLOSED);
    expect(reference).toEqual({
      text: TOOL_CALL_OPEN + '{"name":"f"}' + '"}' + TOOL_CALL_OPEN + '{"name":"f"}' + TOOL_CALL_OPEN,
      calls: [],
    });
    // These are the splits that cut the fence in the reported divergence.
    for (const at of [22, 23, 24]) {
      expect(streamed([FENCE_THEN_UNCLOSED.slice(0, at), FENCE_THEN_UNCLOSED.slice(at)])).toEqual(reference);
    }
  });
});

describe("transcript rendering", () => {
  it("renders every role", () => {
    const messages: InternalMessage[] = [
      { role: "system", text: "You are helpful." },
      { role: "user", text: "Hi" },
      { role: "assistant", text: "Hello", toolCalls: [{ id: "call_1", name: "get_weather", arguments: '{"city":"Hanoi"}' }] },
      { role: "tool", text: "22C", toolCallId: "call_1", name: "get_weather" },
    ];
    const transcript = renderTranscript(messages);
    expect(transcript).toContain("[system]\nYou are helpful.");
    expect(transcript).toContain("[user]\nHi");
    expect(transcript).toContain("get_weather");
    expect(transcript).toContain("[tool result for get_weather]\n22C");
    expect(transcript).toContain("earlier part of this conversation");
  });

  it("labels an unnamed tool result with the call it answers", () => {
    // P-11: OpenAI's `role: "tool"` message and the Responses
    // `function_call_output` identify their call through `tool_call_id` /
    // `call_id` only, and the Responses adapter cannot set `name` at all. With
    // parallel results the model therefore saw anonymous, out-of-order turns it
    // could not attribute to a call. The transcript recovers the name from the
    // assistant turn that declared the call.
    const transcript = renderTranscript([
      {
        role: "assistant",
        text: "",
        toolCalls: [
          { id: "call_a", name: "get_weather", arguments: '{"city":"Hanoi"}' },
          { id: "call_b", name: "get_time", arguments: '{"zone":"ICT"}' },
        ],
      },
      { role: "tool", text: "22C", toolCallId: "call_b" },
      { role: "tool", text: "sunny", toolCallId: "call_a" },
      // An explicit name stays authoritative when the client sends one.
      { role: "tool", text: "night", toolCallId: "call_b", name: "renamed_tool" },
    ]);

    expect(transcript).toContain("[tool result for get_time]\n22C");
    expect(transcript).toContain("[tool result for get_weather]\nsunny");
    expect(transcript).toContain("[tool result for renamed_tool]\nnight");
  });

  it("notes attachments instead of inlining their bytes", () => {
    const transcript = renderTranscript([
      {
        role: "user",
        text: "Look at this",
        attachments: [{ data: "AAAA", mime: "image/png", kind: "image", name: "cat.png" }],
      },
    ]);
    expect(transcript).toContain("[attached image: cat.png]");
    expect(transcript).not.toContain("AAAA");
  });

  it("returns an empty string for an empty conversation", () => {
    expect(renderTranscript([])).toBe("");
  });

  it("renders a single tool result turn", () => {
    expect(renderToolResult({ role: "tool", text: "done", toolCallId: "call_1", name: "bash" })).toBe(
      "[tool result for bash]\ndone",
    );
  });
});
