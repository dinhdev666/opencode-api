import { describe, expect, it } from "vitest";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { createLogger } from "../src/logger.js";
import { createMetrics, type Metrics } from "../src/metrics/registry.js";
import { ApiError } from "../src/errors.js";
import {
  BRIDGE_DENIED_ACTIONS,
  collectCompletion,
  runCompletion,
  type CompletionDeps,
} from "../src/upstream/completion.js";
import { EventHub, type EventListener } from "../src/upstream/events.js";
import { ModelRegistry } from "../src/upstream/models.js";
import { SessionStore, deriveKey } from "../src/upstream/sessions.js";
import { TOOL_CALL_CLOSE, TOOL_CALL_OPEN, createToolBridge } from "../src/adapter/common/tools.js";
import type { CompletionEvent, InternalRequest, ToolDefinition } from "../src/types/internal.js";
import type { OpencodeEvent } from "../src/types/opencode.js";
import { OpencodeClient } from "../src/upstream/client.js";
import type { UpstreamProcess } from "../src/upstream/process.js";
import { aggregate, defaultModels, testConfig } from "./helpers/context.js";

interface Harness {
  deps: CompletionDeps;
  sessions: SessionStore;
  metrics: Metrics;
  createSessionCalls: Array<Record<string, unknown>>;
  promptCalls: Array<{ sessionId: string; text: string; files: unknown[] }>;
  /** Options every `prompt()` call received. */
  promptOptions: Array<{ signal?: AbortSignal }>;
    /** Session ids passed to `client.deleteSession()`. */
  deletedSessions: string[];
  /** Session ids passed to `client.interrupt()`. */
  interruptCalls: string[];
  /** A promise that resolves once `prompt()` has been called at least once. */
  waitForPrompt: () => Promise<void>;
}

/** One metric series out of `registry.getMetricsAsJSON()`. */
interface MetricSeries {
  labels: Record<string, string>;
  value: number;
}

/** Read every series of one counter/gauge. */
async function metricSeries(metrics: Metrics, name: string): Promise<MetricSeries[]> {
  const json = (await metrics.registry.getMetricsAsJSON()) as unknown as Array<{
    name: string;
    values?: Array<{ labels?: Record<string, string>; value: number }>;
  }>;
  const entry = json.find((item) => item.name === name);
  return (entry?.values ?? []).map((value) => ({ labels: value.labels ?? {}, value: value.value }));
}

function matches(labels: Record<string, string>, expected: Record<string, string>): boolean {
  return Object.entries(expected).every(([key, value]) => labels[key] === value);
}

/**
 * Build completion dependencies whose upstream is a scripted event source.
 * The script runs as soon as `prompt()` is called, exactly like the real server.
 */
function harness(
  script: (sessionId: string, call: number) => OpencodeEvent[],
  configOverrides: Parameters<typeof testConfig>[0] = {},
  options: {
    ensureConnected?: () => Promise<boolean>;
    promptAbortsWithSignal?: boolean;
    /** Fail `prompt()` with this error after its first successful call. */
    failPromptsAfterFirst?: () => Error;
  } = {},
): Harness {
  const config = testConfig({ modelCacheTtlMs: 60_000, ...configOverrides });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });

  const listeners = new Map<string, Set<EventListener>>();
  const createSessionCalls: Array<Record<string, unknown>> = [];
  const promptCalls: Array<{ sessionId: string; text: string; files: unknown[] }> = [];
  const promptOptions: Array<{ signal?: AbortSignal }> = [];
  const deletedSessions: string[] = [];
  const interruptCalls: string[] = [];
  let markPrompted: () => void = () => undefined;
  const prompted = new Promise<void>((resolve) => {
    markPrompted = resolve;
  });
  let callCount = 0;

  const events = {
    subscribe(sessionId: string, listener: EventListener) {
      const set = listeners.get(sessionId) ?? new Set<EventListener>();
      set.add(listener);
      listeners.set(sessionId, set);
      return () => {
        set.delete(listener);
      };
    },
    ensureConnected: options.ensureConnected ?? (async () => true),
    start: () => undefined,
    stop: async () => undefined,
    onReconnect: () => () => undefined,
  } as unknown as EventHub;

  const client = {
    async listModels() {
      return defaultModels();
    },
    async listProviders() {
      return [];
    },
    async listAgents() {
      return [{ id: "build", name: "Build", mode: "primary", hidden: false, request: {} }];
    },
    async createSession(payload: Record<string, unknown>) {
      createSessionCalls.push(payload);
      return { id: "ses_test", projectID: "p", cost: 0, tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } }, time: { created: 0, updated: 0 }, location: { directory: "/tmp" } };
    },
    async prompt(sessionId: string, text: string, files: unknown[] = [], requestOptions: { signal?: AbortSignal } = {}) {
      promptCalls.push({ sessionId, text, files });
      promptOptions.push(requestOptions);
      markPrompted();
      if (options.failPromptsAfterFirst !== undefined && promptCalls.length > 1) {
        // The upstream rejects the turn after the session was created: the
        // orchestrator sees a failure with a fresh (never committed) session.
        throw options.failPromptsAfterFirst();
      }
      if (options.promptAbortsWithSignal === true) {
        // Never resolves on its own: only the caller's signal can settle it,
        // exactly like a real request against a hung upstream.
        return await new Promise<{ id: string }>((_resolve, reject) => {
          requestOptions.signal?.addEventListener(
            "abort",
            () => reject(new ApiError(499, "timeout_error", "Client closed the request.")),
            { once: true },
          );
        });
      }
      const scripted = script(sessionId, callCount++);
      queueMicrotask(() => {
        for (const event of scripted) {
          for (const listener of listeners.get(sessionId) ?? []) listener(event);
        }
      });
      return { id: "msg_user" };
    },
    async interrupt(sessionId: string) {
      interruptCalls.push(sessionId);
      return undefined;
    },
    async deleteSession(sessionId: string) {
      deletedSessions.push(sessionId);
      return undefined;
    },
  } as unknown as OpencodeClient;

  const models = new ModelRegistry(client, config, log);
  const sessions = new SessionStore(config, log, metrics);

  return {
    deps: { client, events, models, sessions, config, log, metrics },
    sessions,
    metrics,
    createSessionCalls,
    promptCalls,
    promptOptions,
    deletedSessions,
    interruptCalls,
    waitForPrompt: async () => {
      await prompted;
    },
  };
}

function event(type: string, data: Record<string, unknown>): OpencodeEvent {
  return { id: `evt_${type}`, type, data: { sessionID: "ses_test", ...data } };
}

function request(overrides: Partial<InternalRequest> = {}): InternalRequest {
  return {
    surface: "openai.chat",
    model: "opencode/seaglass-alpha-free",
    messages: [{ role: "user", text: "Hello" }],
    stream: false,
    tools: [],
    ...overrides,
  };
}

/** A canonical single-step turn. */
function simpleTurn(text: string, finish = "stop"): OpencodeEvent[] {
  return [
    event("session.step.started", { assistantMessageID: "msg_a1", agent: "build", model: { providerID: "opencode", id: "seaglass-alpha-free" }, started: 0 }),
    event("session.text.started", { assistantMessageID: "msg_a1", ordinal: 0 }),
    ...text.split(" ").map((word, index) => event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: index === 0 ? word : ` ${word}` })),
    event("session.step.ended", { assistantMessageID: "msg_a1", finish, tokens: { input: 100, output: 5, reasoning: 0, cache: { read: 10, write: 0 } } }),
    event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
  ];
}

const WEATHER: ToolDefinition = { name: "get_weather", description: "weather", parameters: { type: "object" } };

/** The `permissions` array the harness captured for one `createSession` call. */
function capturedPermissions(
  createSessionCalls: Array<Record<string, unknown>>,
  index = 0,
): Array<{ action: string; resource: string; effect: string }> | undefined {
  return createSessionCalls[index]?.["permissions"] as
    | Array<{ action: string; resource: string; effect: string }>
    | undefined;
}

describe("collectCompletion", () => {
  it("aggregates text, usage and the finish reason", async () => {
    const { deps } = harness(() => simpleTurn("Hello world"));
    const result = await collectCompletion(request(), deps);

    expect(result.text).toBe("Hello world");
    expect(result.finishReason).toBe("stop");
    expect(result.usage.inputTokens).toBe(100);
    expect(result.usage.outputTokens).toBe(5);
    expect(result.usage.cacheReadTokens).toBe(10);
    expect(result.usage.totalTokens).toBe(105);
    expect(result.messageId).toBe("msg_a1");
    expect(result.agent).toBe("build");
  });

  it("maps an upstream length finish", async () => {
    const { deps } = harness(() => simpleTurn("truncated", "length"));
    const result = await collectCompletion(request(), deps);
    expect(result.finishReason).toBe("length");
  });

  it("applies the requested thinking-effort variant", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("ok"));
    await collectCompletion(request({ reasoning: { enabled: true, effort: "high" } }), deps);
    const model = createSessionCalls[0]?.["model"] as { variant?: string } | undefined;
    expect(model?.variant).toBe("high");
  });

  it("suppresses reasoning output when the caller did not ask for it", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.reasoning.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "secret thinking" }),
      event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "answer" }),
      event("session.step.ended", { assistantMessageID: "msg_a1", finish: "stop", tokens: { input: 1, output: 1, reasoning: 9, cache: { read: 0, write: 0 } } }),
      event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
    ]);
    const result = await collectCompletion(request(), deps);
    expect(result.text).toBe("answer");
    // Reasoning is dropped entirely when the caller did not request it.
    expect(result.reasoning).toBe("");
    expect(result.reasoningEnabled).toBe(false);
  });

  it("surfaces reasoning when thinking effort was requested", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.reasoning.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "step by step" }),
      event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "4" }),
      event("session.step.ended", { assistantMessageID: "msg_a1", finish: "stop", tokens: { input: 1, output: 1, reasoning: 9, cache: { read: 0, write: 0 } } }),
      event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
    ]);
    const result = await collectCompletion(request({ reasoning: { enabled: true, effort: "medium" } }), deps);
    expect(result.reasoningEnabled).toBe(true);
    expect(result.reasoning).toBe("step by step");
  });

  it("uses a consolidated text_end when the provider sent no deltas", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.text.ended", { assistantMessageID: "msg_a1", ordinal: 0, text: "all at once" }),
      event("session.step.ended", { assistantMessageID: "msg_a1", finish: "stop", tokens: { input: 1, output: 1, reasoning: 0, cache: { read: 0, write: 0 } } }),
      event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
    ]);

    const result = await collectCompletion(request(), deps);
    // The buffered answer used to be empty when the provider skipped the deltas.
    expect(result.text).toBe("all at once");
  });

  it("keeps the deltas when a step-level text_end is shorter than them", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "First" }),
      event("session.text.ended", { assistantMessageID: "msg_a1", ordinal: 0, text: "First" }),
      event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: " second" }),
      event("session.text.ended", { assistantMessageID: "msg_a1", ordinal: 0, text: " second" }),
      event("session.step.ended", { assistantMessageID: "msg_a1", finish: "stop", tokens: { input: 1, output: 1, reasoning: 0, cache: { read: 0, write: 0 } } }),
      event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
    ]);

    const result = await collectCompletion(request(), deps);
    expect(result.text).toBe("First second");
  });

  it("turns a prompt-level tool envelope into tool calls", async () => {
    const envelope = `${TOOL_CALL_OPEN}{"name":"get_weather","arguments":{"city":"Hanoi"}}${TOOL_CALL_CLOSE}`;
    const { deps } = harness(() => simpleTurn(`Let me check ${envelope}`));
    const result = await collectCompletion(
      request({
        tools: [{ name: "get_weather", description: "weather", parameters: { type: "object" } }],
        toolChoice: "auto",
      }),
      deps,
    );
    expect(result.calls).toHaveLength(1);
    expect(result.calls[0]?.name).toBe("get_weather");
    expect(result.calls[0]?.arguments).toBe('{"city":"Hanoi"}');
    expect(result.text.trim()).toBe("Let me check");
    // The upstream turn finishes with `stop`; the bridged call must still be
    // reported as `tool_calls` so clients continue the tool loop.
    expect(result.finishReason).toBe("tool_calls");
  });

  it("filters the tool envelope out of a consolidated text_end", async () => {
    // A bridged turn whose text arrives only through `session.text.ended`: the
    // consolidated text is the *raw* step text, so yielding it verbatim made
    // every consumer's "adopt only when longer" rule fire and leaked the
    // internal marker into `content` next to the parsed `tool_calls`.
    const envelope = `${TOOL_CALL_OPEN}{"name":"get_weather","arguments":{"city":"Hanoi"}}${TOOL_CALL_CLOSE}`;
    const turn = (): OpencodeEvent[] => [
      event("session.step.started", { assistantMessageID: "msg_a1", agent: "build", model: { providerID: "opencode", id: "seaglass-alpha-free" }, started: 0 }),
      event("session.text.ended", { assistantMessageID: "msg_a1", ordinal: 0, text: envelope }),
      event("session.step.ended", { assistantMessageID: "msg_a1", finish: "stop", tokens: { input: 100, output: 5, reasoning: 0, cache: { read: 10, write: 0 } } }),
      event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
    ];
    const options: Partial<InternalRequest> = { tools: [WEATHER], toolChoice: "auto" };

    const collected = await collectCompletion(request(options), harness(() => turn()).deps);
    expect(collected.text).toBe("");
    expect(collected.calls).toHaveLength(1);

    const streamed: string[] = [];
    for await (const item of runCompletion(request(options), harness(() => turn()).deps)) {
      if (item.kind === "text_end") streamed.push(item.text);
    }
    expect(streamed.join("")).not.toContain(TOOL_CALL_OPEN);
  });

  it("forwards the tool protocol in the prompt", async () => {
    const { deps, promptCalls } = harness(() => simpleTurn("ok"));
    await collectCompletion(
      request({ tools: [{ name: "get_weather", description: "weather", parameters: { type: "object" } }] }),
      deps,
    );
    expect(promptCalls[0]?.text).toContain("# Tool calling");
    expect(promptCalls[0]?.text).toContain("get_weather");
    expect(promptCalls[0]?.text).toContain("Hello");
  });

  it("asks for a single bridged call when parallel tool calls are disabled", async () => {
    const { deps, promptCalls } = harness(() => simpleTurn("ok"));
    await collectCompletion(
      request({
        tools: [{ name: "get_weather", description: "weather", parameters: { type: "object" } }],
        parallelToolCalls: false,
      }),
      deps,
    );
    expect(promptCalls[0]?.text).toContain("at most one tool call block");
  });

  it("denies the native tools whenever the request declares tools, even with tool_choice none", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("ok"));
    await collectCompletion(request({ tools: [WEATHER], toolChoice: "none" }), deps);

    const permissions = capturedPermissions(createSessionCalls);
    expect(permissions?.map((rule) => rule.action).sort()).toEqual([...BRIDGE_DENIED_ACTIONS].sort());
    expect(permissions?.every((rule) => rule.effect === "deny" && rule.resource === "*")).toBe(true);
  });

  it("leaves the agent unrestricted for a request that declares no tools", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("ok"));
    await collectCompletion(request({ toolChoice: "none" }), deps);
    expect(capturedPermissions(createSessionCalls)).toBeUndefined();
  });

  it("honours OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS=false", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("ok"), { toolBridgeDenyNativeTools: false });
    await collectCompletion(request({ tools: [WEATHER] }), deps);
    expect(capturedPermissions(createSessionCalls)).toBeUndefined();
  });

  it("bridges with the deny rules when tools are declared", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("ok"));
    await collectCompletion(request({ tools: [WEATHER] }), deps);
    expect(capturedPermissions(createSessionCalls)).toHaveLength(BRIDGE_DENIED_ACTIONS.length);
  });

  it("renders the requested JSON output format into the prompt", async () => {
    const { deps, promptCalls } = harness(() => simpleTurn('{"ok":true}'));
    await collectCompletion(
      request({
        responseFormat: {
          type: "json_schema",
          name: "answer",
          schema: { type: "object", properties: { ok: { type: "boolean" } } },
        },
      }),
      deps,
    );

    const text = promptCalls[0]?.text ?? "";
    expect(text).toContain("# Response format");
    expect(text).toContain("single valid JSON value");
    expect(text).toContain("Schema name: answer");
    expect(text).toContain('"ok"');
  });

  it("adds no JSON instruction when the caller did not ask for one", async () => {
    const { deps, promptCalls } = harness(() => simpleTurn("ok"));
    await collectCompletion(request(), deps);
    expect(promptCalls[0]?.text).not.toContain("# Response format");
  });

  it("replays earlier turns as a transcript on the first request", async () => {
    const { deps, promptCalls } = harness(() => simpleTurn("4"));
    await collectCompletion(
      request({
        messages: [
          { role: "system", text: "Be brief." },
          { role: "user", text: "Hi" },
          { role: "assistant", text: "Hello" },
          { role: "user", text: "What is 2+2?" },
        ],
      }),
      deps,
    );
    const text = promptCalls[0]?.text ?? "";
    expect(text).toContain("[system]\nBe brief.");
    expect(text).toContain("[assistant]\nHello");
    expect(text.trimEnd().endsWith("What is 2+2?")).toBe(true);
  });

  it("sends attachments from every user turn as inline data URIs", async () => {
    const { deps, promptCalls } = harness(() => simpleTurn("ok"));
    await collectCompletion(
      request({
        model: "opencode/deepseek-v4.1-flash-free",
        messages: [
          { role: "user", text: "look", attachments: [{ data: "AAAA", mime: "image/png", kind: "image", name: "a.png" }] },
          { role: "assistant", text: "nice" },
          { role: "user", text: "and now", attachments: [{ data: "BBBB", mime: "image/jpeg", kind: "image", name: "b.jpg" }] },
        ],
      }),
      deps,
    );
    const files = promptCalls[0]?.files as Array<{ uri: string; name?: string }> | undefined;
    expect(files).toHaveLength(2);
    expect(files?.[0]?.uri).toBe("data:image/png;base64,AAAA");
    expect(files?.[1]?.name).toBe("b.jpg");
  });

  it("rejects an unsupported modality before contacting the upstream", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("ok"));
    await expect(
      collectCompletion(
        request({
          model: "opencode/big-pickle",
          messages: [
            { role: "user", text: "look", attachments: [{ data: "AAAA", mime: "image/png", kind: "image", name: "a.png" }] },
          ],
        }),
        deps,
      ),
    ).rejects.toMatchObject({ status: 400, code: "unsupported_modality" });
    expect(createSessionCalls).toHaveLength(0);
  });

  it("rejects an unknown model before contacting the upstream", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("ok"));
    await expect(collectCompletion(request({ model: "opencode/nope" }), deps)).rejects.toMatchObject({ status: 404 });
    expect(createSessionCalls).toHaveLength(0);
  });

  it("maps an upstream rate limit to HTTP 429 with a retry hint", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.step.failed", {
        assistantMessageID: "msg_a1",
        error: { type: "provider.free-limit", message: "Free usage limit reached.", status: 429, retryAfterMs: 60_000 },
      }),
    ]);
    await expect(collectCompletion(request(), deps)).rejects.toMatchObject({
      status: 429,
      kind: "rate_limit_error",
      retryAfterMs: 60_000,
    });
  });

  it("reports an upstream server failure as 503", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.execution.failed", { error: { type: "provider.error", message: "boom", status: 502 } }),
    ]);
    await expect(collectCompletion(request(), deps)).rejects.toMatchObject({ status: 503 });
  });

  it("exposes native OpenCode tool activity separately", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.tool.input.started", { assistantMessageID: "msg_a1", id: "tool_1", name: "bash" }),
      event("session.tool.called", { assistantMessageID: "msg_a1", id: "tool_1", input: { command: "ls" }, executed: true }),
      event("session.tool.success", { assistantMessageID: "msg_a1", id: "tool_1", executed: true }),
      event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "done" }),
      event("session.step.ended", { assistantMessageID: "msg_a1", finish: "stop", tokens: { input: 1, output: 1, reasoning: 0, cache: { read: 0, write: 0 } } }),
      event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
    ]);
    const result = await collectCompletion(request(), deps);
    expect(result.nativeTools.map((activity) => activity.status)).toEqual(["started", "called", "succeeded"]);
    expect(result.nativeTools[1]?.input).toEqual({ command: "ls" });
    expect(result.calls).toEqual([]);
  });

  it("attributes every native tool event to the name announced by its input.started frame", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.tool.input.started", { assistantMessageID: "msg_a1", id: "tool_1", name: "bash" }),
      event("session.tool.called", { assistantMessageID: "msg_a1", id: "tool_1", input: { command: "ls" } }),
      event("session.tool.success", { assistantMessageID: "msg_a1", id: "tool_1" }),
      event("session.tool.input.started", { assistantMessageID: "msg_a1", id: "tool_2", name: "webfetch" }),
      event("session.tool.failed", { assistantMessageID: "msg_a1", id: "tool_2", error: { message: "blocked" } }),
      event("session.step.ended", {
        assistantMessageID: "msg_a1",
        finish: "stop",
        tokens: { input: 1, output: 1, reasoning: 0, cache: { read: 0, write: 0 } },
      }),
      event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
    ]);
    const result = await collectCompletion(request(), deps);

    // The name used to be recovered by scanning `nativeTools` backwards for every
    // `called`/`success`/`failed` frame (O(k²) per turn); the id → name map must
    // attribute each event identically.
    expect(result.nativeTools.map((activity) => `${activity.status}:${activity.name}`)).toEqual([
      "started:bash",
      "called:bash",
      "succeeded:bash",
      "started:webfetch",
      "failed:webfetch",
    ]);
  });

  it("keeps an empty tool name when the lifecycle frame arrives out of order", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      // `called` before the only event that carries the name: the old backward
      // scan also yielded `""` in this case, and the map must not invent one.
      event("session.tool.called", { assistantMessageID: "msg_a1", id: "tool_1", input: { command: "ls" } }),
      event("session.tool.input.started", { assistantMessageID: "msg_a1", id: "tool_1", name: "bash" }),
      event("session.tool.success", { assistantMessageID: "msg_a1", id: "tool_1" }),
      event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
    ]);
    const result = await collectCompletion(request(), deps);

    expect(result.nativeTools.map((activity) => `${activity.status}:${activity.name}`)).toEqual([
      "called:",
      "started:bash",
      "succeeded:bash",
    ]);
  });

  it("fails fast when the event stream is not connected", async () => {
    const { deps, promptCalls, sessions } = harness(() => simpleTurn("ok"), {}, { ensureConnected: async () => false });

    // Seed a record under the key and session id the request will use, so the
    // assertion below cannot pass on an empty list. `acquire()` cannot reuse it
    // (the pending slice would be empty), so `prepare()` creates the same id and
    // the failure path targets exactly this record.
    const key = deriveKey({
      model: "opencode/seaglass-alpha-free",
      agent: "build",
      messages: [{ role: "user", text: "Hello" }],
      toolsHash: "none",
      permissionProfile: "default",
    });
    sessions.commit(key, "ses_test", {
      model: "opencode/seaglass-alpha-free",
      agent: "build",
      messages: [{ role: "user", text: "Hello" }],
      toolsHash: "none",
      permissionProfile: "default",
    });
    expect(sessions.list()).toHaveLength(1);

    await expect(collectCompletion(request(), deps)).rejects.toMatchObject({
      status: 503,
      code: "event_stream_unavailable",
    });

    // No upstream turn may be started without a stream to receive its events.
    expect(promptCalls).toHaveLength(0);
    // The failed turn must drop the record, not merely unlock it: a session that
    // produced no answer is not reusable.
    expect(sessions.list()).toHaveLength(0);
    expect(
      sessions.acquire({
        key,
        model: "opencode/seaglass-alpha-free",
        agent: "build",
        messages: [{ role: "user", text: "Hello" }],
        toolsHash: "none",
        permissionProfile: "default",
      }).reason,
    ).toBe("no-record");
  });

  it("yields an error event instead of throwing when the stale-session replay fails", async () => {
    const { deps, sessions } = harness((_sessionId, call) => {
      if (call === 0) return simpleTurn("Hi there");
      if (call === 1) throw new ApiError(404, "not_found_error", "session vanished upstream");
      throw new ApiError(500, "internal_error", "replay failed");
    });

    await collectCompletion(
      request({ conversationKey: "stale-replay", messages: [{ role: "user", text: "Hello" }] }),
      deps,
    );
    expect(sessions.list()).toHaveLength(1);

    const events: CompletionEvent[] = [];
    let thrown: unknown;
    try {
      for await (const item of runCompletion(
        request({
          conversationKey: "stale-replay",
          messages: [
            { role: "user", text: "Hello" },
            { role: "assistant", text: "Hi there" },
            { role: "user", text: "again" },
          ],
        }),
        deps,
      )) {
        events.push(item);
      }
    } catch (error) {
      thrown = error;
    }

    expect(thrown).toBeUndefined();
    expect(events.at(-1)?.kind).toBe("error");
    // Both the vanished session and the failed replacement must be dropped, not
    // merely unlocked: the next turn has to start a fresh upstream session.
    expect(sessions.list()).toHaveLength(0);
  });

  it("caches the replayed session under the conversation key so the next turn reuses it", async () => {
    const { deps, sessions, createSessionCalls } = harness((_sessionId, call) => {
      if (call === 0) return simpleTurn("Hi there");
      if (call === 1) throw new ApiError(404, "not_found_error", "session vanished upstream");
      return simpleTurn("recovered");
    });

    const first = [{ role: "user" as const, text: "Hello" }];
    const second = [...first, { role: "assistant" as const, text: "Hi there" }, { role: "user" as const, text: "again" }];

    await collectCompletion(request({ conversationKey: "stale-replay", messages: first }), deps);
    await collectCompletion(request({ conversationKey: "stale-replay", messages: second }), deps);

    // One session for the first turn, one for the replay.
    expect(createSessionCalls).toHaveLength(2);

    // The replacement must be cached under the conversation key, not under the
    // one-shot `:fresh:` key the replay used to derive.
    const records = sessions.list();
    expect(records).toHaveLength(1);
    expect(records[0]?.key).toBe("stale-replay");
    expect(records[0]?.busy).toBe(false);

    // A third turn with the same conversation key reuses it instead of creating
    // yet another upstream session.
    await collectCompletion(
      request({
        conversationKey: "stale-replay",
        messages: [...second, { role: "assistant", text: "recovered" }, { role: "user", text: "one more" }],
      }),
      deps,
    );
    expect(createSessionCalls).toHaveLength(2);
  });

  it("emits exactly one start when a sticky session is replayed", async () => {
    const { deps } = harness((_sessionId, call) => {
      if (call === 0) return simpleTurn("Hi there");
      if (call === 1) throw new ApiError(404, "not_found_error", "session vanished upstream");
      return simpleTurn("recovered");
    });

    const first = [{ role: "user" as const, text: "Hello" }];
    await collectCompletion(request({ conversationKey: "single-start", messages: first }), deps);

    const events: CompletionEvent[] = [];
    for await (const item of runCompletion(
      request({
        conversationKey: "single-start",
        messages: [...first, { role: "assistant", text: "Hi there" }, { role: "user", text: "again" }],
      }),
      deps,
    )) {
      events.push(item);
    }

    const starts = events.filter((item) => item.kind === "start");
    // Before the fix `execute()` yielded `start` before prompting, so the replay
    // produced a second one: `/v1/messages` sent two `message_start` frames and
    // `/v1/responses` mixed the old and the new session identity.
    expect(starts).toHaveLength(1);
    expect(starts[0]?.kind === "start" && starts[0].reusedSession).toBe(false);
    expect(events.filter((item) => item.kind === "text_delta").length).toBeGreaterThan(0);
  });

  it("replays a sticky session that vanished upstream instead of returning 400", async () => {
    // A real `OpencodeClient` against a stub HTTP upstream: `fromUpstreamError()`
    // is what rewrites the upstream 404, so the stale-session recovery only runs
    // if the classifier preserves it.
    const created: string[] = [];
    const prompts: Array<{ sessionId: string; body: { text?: string } }> = [];
    /** Sessions the stub answers with 404, i.e. that vanished upstream. */
    const vanished = new Set<string>();
    let sessionSeq = 0;

    const server = http.createServer((incoming, response) => {
      const chunks: Buffer[] = [];
      incoming.on("data", (chunk: Buffer) => chunks.push(chunk));
      incoming.on("end", () => {
        const path = incoming.url ?? "";
        const raw = Buffer.concat(chunks).toString("utf8");
        const send = (status: number, payload: unknown): void => {
          response.writeHead(status, { "content-type": "application/json" });
          response.end(JSON.stringify(payload));
        };
        if (path === "/api/model") {
          send(200, { data: defaultModels() });
          return;
        }
        if (path === "/api/agent") {
          send(200, { data: [{ id: "build", name: "Build", mode: "primary", hidden: false, request: {} }] });
          return;
        }
        if (path === "/api/provider") {
          send(200, { data: [] });
          return;
        }
        if (incoming.method === "POST" && path === "/api/session") {
          sessionSeq += 1;
          const id = `ses_${sessionSeq}`;
          created.push(id);
          send(200, { data: { id } });
          return;
        }
        const prompt = /^\/api\/session\/([^/]+)\/prompt$/.exec(path);
        if (incoming.method === "POST" && prompt) {
          const sessionId = prompt[1] ?? "";
          prompts.push({ sessionId, body: JSON.parse(raw) as { text?: string } });
          if (vanished.has(sessionId)) {
            send(404, { message: "session not found", _tag: "NotFound" });
            return;
          }
          send(200, { data: { id: "msg_1" } });
          // Complete the turn on the event stream, exactly like the real server.
          // The step frame matters: a turn always announces `session.step.started`
          // before it can end, and the orchestrator holds a frame that can only
          // *end* a turn until one that can only *belong to* it has arrived — a
          // terminal frame alone cannot be attributed to this turn rather than to
          // a previous one of the same reused session.
          queueMicrotask(() => {
            for (const listener of listeners.get(sessionId) ?? []) {
              listener(
                event("session.step.started", {
                  assistantMessageID: "msg_2",
                  agent: "build",
                  model: { providerID: "opencode", id: "seaglass-alpha-free" },
                  started: 0,
                }),
              );
            }
          });
          queueMicrotask(() => {
            for (const listener of listeners.get(sessionId) ?? []) {
              listener(event("session.execution.succeeded", { assistantMessageID: "msg_2" }));
            }
          });
          return;
        }
        send(404, { message: `no route for ${path}` });
      });
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

    const config = testConfig({ modelCacheTtlMs: 60_000, upstreamUrl: base, upstreamAutostart: false });
    const log = createLogger(config);
    const metrics = createMetrics({ enabled: false });
    const listeners = new Map<string, Set<EventListener>>();
    const events = {
      subscribe(sessionId: string, listener: EventListener) {
        const set = listeners.get(sessionId) ?? new Set<EventListener>();
        set.add(listener);
        listeners.set(sessionId, set);
        return () => {
          set.delete(listener);
        };
      },
      ensureConnected: async () => true,
      start: () => undefined,
      stop: async () => undefined,
      onReconnect: () => () => undefined,
    } as unknown as EventHub;
    const upstream = {
      resolve: async () => ({ url: base, password: undefined, source: "env" as const }),
      markStale: () => undefined,
    } as unknown as UpstreamProcess;
    const client = new OpencodeClient(upstream, config, log, metrics);
    const models = new ModelRegistry(client, config, log);
    const sessions = new SessionStore(config, log, metrics);
    const deps: CompletionDeps = { client, events, models, sessions, config, log, metrics };

    try {
      const first = request({ conversationKey: "stale-http", messages: [{ role: "user", text: "Hello" }] });
      const firstResult = await collectCompletion(first, deps);
      expect(created).toEqual(["ses_1"]);
      expect(firstResult.finishReason).toBe("stop");

      // The upstream server restarted (`markStale()`), which invalidates every
      // cached `ses_*` id at once.
      vanished.add("ses_1");

      const second = request({
        conversationKey: "stale-http",
        messages: [{ role: "user", text: "Hello" }, { role: "assistant", text: "Hi" }, { role: "user", text: "again" }],
      });
      const result = await collectCompletion(second, deps);

      // Pre-fix the upstream 404 became a 400, `isStaleSession()` returned early
      // and the caller saw an error instead of a replayed turn.
      expect(created).toEqual(["ses_1", "ses_2"]);
      expect(result.finishReason).toBe("stop");
      expect(prompts.map((entry) => entry.sessionId)).toEqual(["ses_1", "ses_1", "ses_2"]);
      expect(sessions.list()[0]?.sessionId).toBe("ses_2");
    } finally {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("keeps consuming after a non-tool step end when no bridged call was parsed", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.step.ended", {
        assistantMessageID: "msg_a1",
        finish: "stop",
        tokens: { input: 10, output: 2, reasoning: 0, cache: { read: 0, write: 0 } },
      }),
      event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "late" }),
      event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
    ]);

    const events: CompletionEvent[] = [];
    for await (const item of runCompletion(
      request({ stream: true, tools: [{ name: "get_weather", description: "weather", parameters: { type: "object" } }] }),
      deps,
    )) {
      events.push(item);
    }

    const text = events
      .filter((item): item is Extract<CompletionEvent, { kind: "text_delta" }> => item.kind === "text_delta")
      .map((item) => item.text)
      .join("");
    expect(text).toBe("late");

    const ends = events.filter((item): item is Extract<CompletionEvent, { kind: "end" }> => item.kind === "end");
    expect(ends).toHaveLength(1);
    expect(ends[0]?.finishReason).toBe("stop");
  });
});

/**
 * P0 regression: the bridge filter withholds a `TOOL_CALL_OPEN`-sized lookahead
 * on every delta, so the tail of a step is still in `#pending` when
 * `session.text.ended` arrives. Comparing the consolidated snapshot against the
 * short `stepText` treated that tail as an unseen suffix *and* `finalise()`
 * flushed the same `#pending` afterwards, so a tool-declaring turn delivered the
 * tail of its answer twice.
 */
describe("bridged turn text reconciliation", () => {
  const BRIDGE_TOKENS = { input: 100, output: 5, reasoning: 0, cache: { read: 0, write: 0 } };
  const BRIDGED: Partial<InternalRequest> = { tools: [WEATHER], toolChoice: "auto" };

  /** One step that delivers `text` as a single delta plus an identical snapshot. */
  function echoingStep(messageId: string, text: string): OpencodeEvent[] {
    return [
      event("session.step.started", { assistantMessageID: messageId, agent: "build" }),
      event("session.text.delta", { assistantMessageID: messageId, ordinal: 0, delta: text }),
      event("session.text.ended", { assistantMessageID: messageId, ordinal: 0, text }),
      event("session.step.ended", { assistantMessageID: messageId, finish: "stop", tokens: BRIDGE_TOKENS }),
    ];
  }

  it("delivers an 11-character answer exactly once when its delta and snapshot agree", async () => {
    // 11 characters is shorter than the 21-character lookahead, so `push()`
    // forwards nothing and the whole answer sat in `#pending`.
    const turn = () => [
      ...echoingStep("msg_a1", "Hello world"),
      event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
    ];

    const collected = await collectCompletion(request(BRIDGED), harness(turn).deps);
    expect(collected.text).toBe("Hello world");

    const deltas: string[] = [];
    for await (const item of runCompletion(request(BRIDGED), harness(turn).deps)) {
      if (item.kind === "text_delta") deltas.push(item.text);
    }
    // The streamed channel must agree with the buffered one, exactly once.
    expect(deltas.join("")).toBe("Hello world");
  });

  it("does not repeat the lookahead held back from a longer answer", async () => {
    const answer = "0123456789012345678901234567890123456789";
    const turn = () => [
      ...echoingStep("msg_a1", answer),
      event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
    ];

    const collected = await collectCompletion(request(BRIDGED), harness(turn).deps);
    // The last 21 characters used to be appended a second time by `finalise()`.
    expect(collected.text).toBe(answer);

    const deltas: string[] = [];
    for await (const item of runCompletion(request(BRIDGED), harness(turn).deps)) {
      if (item.kind === "text_delta") deltas.push(item.text);
    }
    expect(deltas.join("")).toBe(answer);
  });

  it("does not compound the tail across the two steps of one turn", async () => {
    const turn = () => [
      ...echoingStep("msg_s1", "Hello world"),
      ...echoingStep("msg_s2", "Second step here"),
      event("session.execution.succeeded", { assistantMessageID: "msg_s2" }),
    ];

    const collected = await collectCompletion(request(BRIDGED), harness(turn).deps);
    expect(collected.text).toBe("Hello worldSecond step here");

    const deltas: string[] = [];
    for await (const item of runCompletion(request(BRIDGED), harness(turn).deps)) {
      if (item.kind === "text_delta") deltas.push(item.text);
    }
    expect(deltas.join("")).toBe("Hello worldSecond step here");
  });

  it("starts every step with a clean bridge filter", async () => {
    // Step 1 ends without a `session.text.ended`, so its withheld lookahead was
    // still in the filter when step 2 began. It was then emitted after step 2's
    // own snapshot, reordering the turn's text.
    const turn = () => [
      event("session.step.started", { assistantMessageID: "msg_s1", agent: "build" }),
      event("session.text.delta", { assistantMessageID: "msg_s1", ordinal: 0, delta: "twenty characters here" }),
      event("session.step.ended", { assistantMessageID: "msg_s1", finish: "stop", tokens: BRIDGE_TOKENS }),
      event("session.step.started", { assistantMessageID: "msg_s2", agent: "build" }),
      event("session.text.ended", { assistantMessageID: "msg_s2", ordinal: 0, text: "Second step" }),
      event("session.step.ended", { assistantMessageID: "msg_s2", finish: "stop", tokens: BRIDGE_TOKENS }),
      event("session.execution.succeeded", { assistantMessageID: "msg_s2" }),
    ];

    const collected = await collectCompletion(request(BRIDGED), harness(turn).deps);
    expect(collected.text).toBe("twenty characters hereSecond step");
  });
});

describe("test helper aggregate", () => {
  it("mirrors every field collectCompletion reads", () => {
    // The helper's `aggregate()` used to drop `native_tool`, `agent`, `model` and
    // `note`, so every buffered adapter test bypassed the real collector and the
    // buffered `x_opencode.native_tool_calls` path was never exercised.
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_helper",
        messageId: "msg_helper",
        model: "opencode/seaglass-alpha-free",
        agent: "plan",
        variant: "high",
        reusedSession: true,
        reasoningEnabled: true,
        note: "helper note",
      },
      { kind: "reasoning_delta", text: "think ", ordinal: 0 },
      { kind: "text_delta", text: "answer", ordinal: 0 },
      { kind: "tool_calls", calls: [{ id: "call_1", name: "lookup", arguments: "{}" }] },
      { kind: "native_tool", activity: { id: "tool_1", name: "bash", status: "called" } },
      {
        kind: "end",
        finishReason: "stop",
        usage: { inputTokens: 3, outputTokens: 4, reasoningTokens: 1, cacheReadTokens: 0, cacheWriteTokens: 0, totalTokens: 8 },
        messageId: "msg_helper",
      },
    ];

    const helper = aggregate(request(), events);
    expect(helper.text).toBe("answer");
    expect(helper.reasoning).toBe("think ");
    expect(helper.calls).toEqual([{ id: "call_1", name: "lookup", arguments: "{}" }]);
    expect(helper.nativeTools).toEqual([{ id: "tool_1", name: "bash", status: "called" }]);
    expect(helper.model).toBe("opencode/seaglass-alpha-free");
    expect(helper.agent).toBe("plan");
    expect(helper.note).toBe("helper note");
    expect(helper.reusedSession).toBe(true);
    expect(helper.reasoningEnabled).toBe(true);
    expect(helper.finishReason).toBe("stop");
    expect(helper.usage.totalTokens).toBe(8);
  });
});

describe("completion outcome metrics", () => {
  it("counts a request timeout as an error with its code", async () => {
    const { deps, metrics } = harness(
      () => [event("session.step.started", { assistantMessageID: "msg_a1" })],
      { upstreamRequestTimeoutMs: 300, upstreamFirstTokenTimeoutMs: 300 },
    );

    await expect(collectCompletion(request(), deps)).rejects.toMatchObject({ status: 504 });

    const series = await metricSeries(metrics, "opencode_api_completions_total");
    const failure = series.find((entry) => matches(entry.labels, { finish_reason: "error" }));
    // Before the fix nothing at all was recorded for a timed-out turn, so an
    // operator could not build a failure-rate panel.
    expect(failure?.value).toBe(1);
    expect(failure?.labels["error_code"]).toBe("timeout_error");
    expect(series.every((entry) => entry.labels["error_code"] !== undefined)).toBe(true);
  });

  it("counts a first-token timeout as an error with its code", async () => {
    const { deps, metrics } = harness(
      () => [event("session.step.started", { assistantMessageID: "msg_a1" })],
      { upstreamRequestTimeoutMs: 5_000, upstreamFirstTokenTimeoutMs: 250 },
    );

    await expect(collectCompletion(request(), deps)).rejects.toMatchObject({ status: 504 });

    const failure = (await metricSeries(metrics, "opencode_api_completions_total")).find((entry) =>
      matches(entry.labels, { finish_reason: "error" }),
    );
    expect(failure?.value).toBe(1);
    expect(failure?.labels["error_code"]).toBe("timeout_error");
  });

  it("counts a scripted step failure once, with the upstream error code", async () => {
    const { deps, metrics } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.step.failed", {
        assistantMessageID: "msg_a1",
        error: { type: "provider.free-limit", message: "Free usage limit reached.", status: 429, retryAfterMs: 1_000 },
      }),
    ]);

    await expect(collectCompletion(request(), deps)).rejects.toMatchObject({ status: 429 });

    const failure = (await metricSeries(metrics, "opencode_api_completions_total")).find((entry) =>
      matches(entry.labels, { finish_reason: "error" }),
    );
    expect(failure?.value).toBe(1);
    expect(failure?.labels["error_code"]).toBe("provider.free-limit");
  });

  it("labels a successful turn with an empty error code", async () => {
    const { deps, metrics } = harness(() => simpleTurn("ok"));
    await collectCompletion(request(), deps);

    const series = await metricSeries(metrics, "opencode_api_completions_total");
    expect(series).toHaveLength(1);
    expect(series[0]?.labels["finish_reason"]).toBe("stop");
    expect(series[0]?.labels["error_code"]).toBe("");
  });

  it("counts a turn the provider finished with `error` under the gateway's own code", async () => {
    // `mapFinish()` turns upstream `finish: "error"` into `FinishReason "error"`,
    // and every surface renders that turn as `502 upstream_error`. Without a code
    // the counter reported the empty label the docs reserve for success, so a
    // panel filtering on a non-empty `error_code` missed the whole class.
    const { deps, metrics } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.step.ended", {
        assistantMessageID: "msg_a1",
        finish: "error",
        tokens: { input: 1, output: 1, reasoning: 0, cache: { read: 0, write: 0 } },
      }),
      event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
    ]);

    await collectCompletion(request(), deps);

    const failure = (await metricSeries(metrics, "opencode_api_completions_total")).find((entry) =>
      matches(entry.labels, { finish_reason: "error" }),
    );
    expect(failure?.value).toBe(1);
    expect(failure?.labels["error_code"]).toBe("upstream_error");
  });

  it("meters why the sticky session was or was not reused", async () => {
    // The store computed the reason on every turn and nothing read it, so a cache
    // that silently stopped matching (a tool-hash or prefix drift) had no signal.
    const { deps, metrics } = harness(() => simpleTurn("Hi there"));

    await collectCompletion(request({ conversationKey: "conv-metric", messages: [{ role: "user", text: "Hello" }] }), deps);
    await collectCompletion(
      request({
        conversationKey: "conv-metric",
        messages: [
          { role: "user", text: "Hello" },
          { role: "assistant", text: "Hi there" },
          { role: "user", text: "More" },
        ],
      }),
      deps,
    );

    const lookups = await metricSeries(metrics, "opencode_api_session_cache_lookups_total");
    const labels = lookups.map((entry) => entry.labels["result"]).sort();
    expect(labels).toEqual(["no-record", "prefix-match"]);
  });

  it("lands every upstream-controlled error code on the same bounded label", async () => {
    // (`docs/ARCHITECTURE.md` §4.3), so these are the only values a failure may
    // put in the label. Two arbitrary upstream `type` values must not each become
    // a new time series in the prom-client registry.
    const allowed = new Set([
      "invalid_request",
      "unsupported_parameter",
      "unsupported_file_reference",
      "unsupported_modality",
      "invalid_attachment",
      "attachment_omitted",
      "attachment_download_failed",
      "attachment_too_large",
      "attachment_not_found",
      "attachment_path_forbidden",
      "remote_media_disabled",
      "local_files_disabled",
      "private_media_blocked",
      "model_not_found",
      "model_disabled",
      "rate_limit_exceeded",
      "metrics_disabled",
      "event_stream_unavailable",
      "event_stream_lost",
      "upstream_unauthorized",
      "upstream_invalid_json",
      "upstream_timeout",
      "upstream_unreachable",
      "upstream_unavailable",
      "provider.free-limit",
      "provider.rate-limit",
      "provider.unavailable",
      "provider.not-found",
      "provider.error",
      "overloaded_error",
      "invalid_request_error",
      "authentication_error",
      "permission_error",
      "not_found_error",
      "rate_limit_error",
      "upstream_error",
      "timeout_error",
      "internal_error",
      "not_implemented_error",
      "other",
      "",
    ]);

    const seen: string[] = [];
    for (const upstreamType of ["made.up-1", "made.up-2", "made.up-3"]) {
      const { deps, metrics } = harness(() => [
        event("session.step.started", { assistantMessageID: "msg_a1" }),
        event("session.step.failed", {
          assistantMessageID: "msg_a1",
          error: { type: upstreamType, message: "upstream exploded.", status: 400 },
        }),
      ]);

      await expect(collectCompletion(request(), deps)).rejects.toMatchObject({ status: 400 });

      const failures = (await metricSeries(metrics, "opencode_api_completions_total")).filter((entry) =>
        matches(entry.labels, { finish_reason: "error" }),
      );
      // Before the fix the label was the raw tag, so every arbitrary value made
      // its own permanent series.
      expect(failures).toHaveLength(1);
      expect(failures[0]?.value).toBe(1);
      const code = failures[0]?.labels["error_code"] ?? "";
      expect(allowed.has(code)).toBe(true);
      seen.push(code);
    }
    // Three unrelated upstream strings share one bounded label value.
    expect(new Set(seen)).toEqual(new Set(["other"]));
  });

  it("counts an unknown model exactly once with a bounded error code", async () => {
    const { deps, metrics, createSessionCalls } = harness(() => simpleTurn("ok"));

    await expect(collectCompletion(request({ model: "opencode/nope" }), deps)).rejects.toMatchObject({
      status: 404,
      code: "model_not_found",
    });
    // The failure happens before any upstream session exists.
    expect(createSessionCalls).toHaveLength(0);

    const failures = (await metricSeries(metrics, "opencode_api_completions_total")).filter((entry) =>
      matches(entry.labels, { finish_reason: "error" }),
    );
    // Pre-fix `prepare()` ran outside the `try`, so a request that failed at
    // model resolution recorded nothing at all and a gateway that failed every
    // request looked idle.
    expect(failures).toHaveLength(1);
    expect(failures[0]?.value).toBe(1);
    expect(failures[0]?.labels["model"]).toBe("unknown");
    expect(failures[0]?.labels["error_code"]).toBe("model_not_found");
  });

  it("counts a pre-flight validation failure once with the resolved model", async () => {
    const { deps, metrics, sessions } = harness(() => simpleTurn("ok"));

    await expect(
      collectCompletion(
        request({
          model: "opencode/big-pickle",
          messages: [
            { role: "user", text: "look", attachments: [{ data: "AAAA", mime: "image/png", kind: "image", name: "a.png" }] },
          ],
        }),
        deps,
      ),
    ).rejects.toMatchObject({ status: 400, code: "unsupported_modality" });
    expect(sessions.list()).toHaveLength(0);

    const failures = (await metricSeries(metrics, "opencode_api_completions_total")).filter((entry) =>
      matches(entry.labels, { finish_reason: "error" }),
    );
    // The model resolved, so the label names it instead of "unknown".
    expect(failures).toHaveLength(1);
    expect(failures[0]?.value).toBe(1);
    expect(failures[0]?.labels["model"]).toBe("opencode/big-pickle");
    expect(failures[0]?.labels["error_code"]).toBe("unsupported_modality");
  });
});

describe("orphaned upstream sessions", () => {
  it("deletes the upstream session of a failed fresh turn exactly once", async () => {
    const harnessed = harness(() => simpleTurn("unused"), {}, {
      failPromptsAfterFirst: () => new ApiError(429, "rate_limit_error", "Free usage limit reached."),
    });

    // A successful first turn commits a record, so the second (failed) turn is
    // the one under test and the session it uses was not created by it.
    await collectCompletion(request({ conversationKey: "orphan-conv", messages: [{ role: "user", text: "Hello" }] }), harnessed.deps);
    expect(harnessed.deletedSessions).toEqual([]);

    const failed = request({
      conversationKey: "orphan-fresh",
      messages: [{ role: "user", text: "Hello" }],
    });
    await expect(collectCompletion(failed, harnessed.deps)).rejects.toMatchObject({ status: 429 });

    // `release()` finds no record for a session created for this turn, so the
    // session-store eviction hook never fires: without the fix the upstream
    // session outlived the failed turn for the life of `opencode serve`.
    expect(harnessed.deletedSessions).toEqual(["ses_test"]);
    expect(harnessed.sessions.list().map((record) => record.key)).not.toContain("orphan-fresh");
  });

  it("does not delete the session of a failed reused turn", async () => {
    const harnessed = harness(() => simpleTurn("Hi there"), {}, {
      failPromptsAfterFirst: () => new ApiError(429, "rate_limit_error", "Free usage limit reached."),
    });

    // Turn 1 creates and commits the sticky session; turn 2 reuses it and then
    // fails. A reused session is deleted by the eviction hook, not here.
    await collectCompletion(request({ conversationKey: "reused-conv", messages: [{ role: "user", text: "Hello" }] }), harnessed.deps);
    await expect(
      collectCompletion(
        request({
          conversationKey: "reused-conv",
          messages: [
            { role: "user", text: "Hello" },
            { role: "assistant", text: "Hi there" },
            { role: "user", text: "again" },
          ],
        }),
        harnessed.deps,
      ),
    ).rejects.toMatchObject({ status: 429 });

    expect(harnessed.deletedSessions).toEqual([]);
  });

  it("never deletes the session of a successful turn", async () => {
    const harnessed = harness(() => simpleTurn("Hi there"));

    await collectCompletion(request({ conversationKey: "ok-conv", messages: [{ role: "user", text: "Hello" }] }), harnessed.deps);
    await collectCompletion(
      request({
        conversationKey: "ok-conv",
        messages: [
          { role: "user", text: "Hello" },
          { role: "assistant", text: "Hi there" },
          { role: "user", text: "again" },
        ],
      }),
      harnessed.deps,
    );

    expect(harnessed.deletedSessions).toEqual([]);
    expect(harnessed.sessions.list()).toHaveLength(1);
  });
});

describe("caller abort propagation", () => {
  it("threads the caller signal into createSession and prompt and releases the slot", async () => {
    const harnessed = harness(
      () => [event("session.step.started", { assistantMessageID: "msg_a1" })],
      {},
      { promptAbortsWithSignal: true },
    );
    const controller = new AbortController();

    // Seed the sticky record the turn reuses, so the slot being held busy is
    // observable. `deliveredCount: 0` makes the whole request pending, which is
    // what `acquire()` needs to hand the record to this turn.
    harnessed.sessions.commit("abort-conv", "ses_test", {
      model: "opencode/seaglass-alpha-free",
      agent: "build",
      messages: [],
      toolsHash: "none",
      permissionProfile: "default",
    });

    let thrown: unknown;
    const seen: CompletionEvent[] = [];
    const consume = (async () => {
      try {
        for await (const item of runCompletion(
          request({ conversationKey: "abort-conv", messages: [{ role: "user", text: "Hello" }] }),
          harnessed.deps,
          { signal: controller.signal },
        )) {
          seen.push(item);
        }
      } catch (error) {
        thrown = error;
      }
    })();

    await harnessed.waitForPrompt();
    // The caller's signal must reach the request that spends the upstream turn,
    // not just the queue wait: without it a disconnect stayed invisible for the
    // whole request budget and the sticky record stayed busy meanwhile.
    expect(harnessed.promptOptions[0]?.signal).toBe(controller.signal);
    expect(harnessed.sessions.list()[0]?.busy).toBe(true);

    controller.abort();
    await consume;

    // The failure surfaces as an `error` event so streaming callers can report it
    // mid-stream; it must be the 499 that marks a caller disconnect.
    expect(thrown).toBeUndefined();
    const failure = seen.at(-1);
    expect(failure?.kind).toBe("error");
    if (failure?.kind !== "error") throw new Error("expected an error event");
    expect(failure.error.status).toBe(499);
    // The failed turn drops the reservation, so the next request is not blocked.
    expect(harnessed.sessions.list()).toHaveLength(0);
  });

  it("does not prompt at all when the request is already aborted", async () => {
    const harnessed = harness(() => simpleTurn("ok"));
    const controller = new AbortController();
    controller.abort();

    await expect(
      collectCompletion(request({ conversationKey: "pre-abort" }), harnessed.deps, { signal: controller.signal }),
    ).rejects.toMatchObject({ status: 499 });
    expect(harnessed.promptCalls).toHaveLength(0);
  });

  it("observes the abort before draining a queued backlog", async () => {
    const harnessed = harness(() => simpleTurn(Array.from({ length: 40 }, (_, index) => `w${index}`).join(" ")), {
      upstreamRequestTimeoutMs: 5_000,
      upstreamFirstTokenTimeoutMs: 5_000,
    });
    harnessed.sessions.commit("queued-abort", "ses_test", {
      model: "opencode/seaglass-alpha-free",
      agent: "build",
      messages: [],
      toolsHash: "none",
      permissionProfile: "default",
    });

    const controller = new AbortController();
    const iterator = runCompletion(
      request({ conversationKey: "queued-abort", messages: [{ role: "user", text: "Hello" }] }),
      harnessed.deps,
      { signal: controller.signal },
    )[Symbol.asyncIterator]();

    const first = await iterator.next();
    expect(first.value?.kind).toBe("start");
    // Every delta and the terminal frame are already queued: `prompt()` scripted
    // them. Aborting must be observed before they are drained — the old order
    // returned the whole backlog first, billed the turn, recorded a success and
    // committed the session.
    controller.abort();

    const rest: CompletionEvent[] = [];
    for (;;) {
      const step = await iterator.next();
      if (step.done === true) break;
      rest.push(step.value);
    }

    expect(rest.filter((item) => item.kind === "text_delta")).toHaveLength(0);
    const failure = rest.at(-1);
    expect(failure?.kind).toBe("error");
    if (failure?.kind !== "error") throw new Error("expected an error event");
    expect(failure.error.status).toBe(499);
    expect(harnessed.sessions.list()).toHaveLength(0);
  });
});

describe("abandoned turn", () => {
  it("does not leave the session record busy when the consumer abandons the generator", async () => {
    const harnessed = harness(() => simpleTurn("Hi there"), {
      upstreamRequestTimeoutMs: 5_000,
      upstreamFirstTokenTimeoutMs: 5_000,
    });

    // Seed the record the turn reuses, otherwise there is no slot to leak.
    harnessed.sessions.commit("abandon-conv", "ses_test", {
      model: "opencode/seaglass-alpha-free",
      agent: "build",
      messages: [],
      toolsHash: "none",
      permissionProfile: "default",
    });

    const iterator = runCompletion(
      request({ conversationKey: "abandon-conv", messages: [{ role: "user", text: "Hello" }] }),
      harnessed.deps,
    );

    // Consume until `finalise()` has yielded its first event (the aggregated
    // `text_end`). That yield happens after `sessionSettled` used to be set but
    // before `sessions.commit()` ran.
    let reachedFinaliseYield = false;
    while (!reachedFinaliseYield) {
      const step = await iterator.next();
      if (step.done === true) throw new Error("the turn ended before finalise yielded");
      reachedFinaliseYield = step.value.kind === "text_end";
    }
    expect(harnessed.sessions.list()[0]?.busy).toBe(true);

    // Abandon the generator mid-`finalise()`. The `finally` in `execute()` must
    // release the record: with `sessionSettled` set too early the release was
    // skipped and the record stayed busy until the sweeper reclaimed it.
    await iterator.return(undefined);

    expect(harnessed.sessions.list()).toHaveLength(0);

    // The abandoned turn is a `cancelled` outcome, not an invisible one:
    // `docs/ARCHITECTURE.md` §4.3 promises an outcome for every exit.
    const cancelled = (await metricSeries(harnessed.metrics, "opencode_api_completions_total")).find((entry) =>
      matches(entry.labels, { finish_reason: "cancelled" }),
    );
    expect(cancelled?.value).toBe(1);
  });
});

describe("terminal frame at the deadline and event-path errors", () => {
  it("keeps a terminal frame that is already queued when the budget expires", async () => {
    const harnessed = harness(() => simpleTurn("late answer"), {
      upstreamRequestTimeoutMs: 40,
      upstreamFirstTokenTimeoutMs: 60_000,
    });

    const iterator = runCompletion(request(), harnessed.deps)[Symbol.asyncIterator]();
    // The first `next()` prompts (queueing every frame) and yields `start`; park
    // past the request deadline before consuming again.
    const first = await iterator.next();
    expect(first.value?.kind).toBe("start");
    await new Promise((resolve) => setTimeout(resolve, 80));

    const rest: CompletionEvent[] = [];
    for (;;) {
      const step = await iterator.next();
      if (step.done === true) break;
      rest.push(step.value);
    }

    // The deadline check used to run before the queue was consulted, so an
    // already-buffered terminal frame was discarded and the turn answered 504.
    expect(rest.at(-1)?.kind).toBe("end");
  });

  it("classifies an event-path upstream failure like the HTTP path", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.execution.failed", {
        assistantMessageID: "msg_a1",
        error: { status: 401, message: "the upstream password is wrong" },
      }),
    ]);

    const error = await collectCompletion(request(), deps).catch((thrown: unknown) => thrown);
    // The HTTP path maps an upstream 401 to `502 upstream_error` (the gateway's
    // credential is wrong, not the caller's); the event path used to answer 400.
    expect(error).toMatchObject({ status: 502, kind: "upstream_error" });
  });

  it("counts the tokens a failed step already burned", async () => {
    const { deps, metrics } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.step.failed", {
        assistantMessageID: "msg_a1",
        tokens: { input: 100, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
        error: { type: "provider.unavailable", message: "the provider is gone", status: 500 },
      }),
    ]);

    const error = await collectCompletion(request(), deps).catch((thrown: unknown) => thrown);
    // `provider.unavailable` is the documented 503 class on both transports, and
    // the failed step's tokens must reach `tokens_total` instead of disappearing
    // with the error.
    expect(error).toMatchObject({ status: 503 });
    const input = (await metricSeries(metrics, "opencode_api_tokens_total")).find((entry) =>
      matches(entry.labels, { direction: "input" }),
    );
    expect(input?.value).toBe(100);
  });
});

describe("runCompletion streaming", () => {
  it("emits deltas in order followed by a single end event", async () => {
    const { deps } = harness(() => simpleTurn("one two three"));
    const kinds: CompletionEvent[] = [];
    for await (const item of runCompletion(request({ stream: true }), deps)) kinds.push(item);

    expect(kinds[0]?.kind).toBe("start");
    expect(kinds.at(-1)?.kind).toBe("end");
    expect(kinds.filter((item) => item.kind === "end")).toHaveLength(1);

    const text = kinds
      .filter((item): item is Extract<CompletionEvent, { kind: "text_delta" }> => item.kind === "text_delta")
      .map((item) => item.text)
      .join("");
    expect(text).toBe("one two three");
  });

  it("carries the upstream assistant id on the step-scoped text_end and reasoning_end", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_step", agent: "build" }),
      event("session.reasoning.delta", { assistantMessageID: "msg_step", ordinal: 0, delta: "weighing" }),
      event("session.reasoning.ended", { assistantMessageID: "msg_step", ordinal: 0, text: "weighing" }),
      event("session.text.delta", { assistantMessageID: "msg_step", ordinal: 0, delta: "answer" }),
      event("session.text.ended", { assistantMessageID: "msg_step", ordinal: 0, text: "answer" }),
      event("session.step.ended", {
        assistantMessageID: "msg_step",
        finish: "stop",
        tokens: { input: 3, output: 2, reasoning: 1, cache: { read: 0, write: 0 } },
      }),
      event("session.execution.succeeded", { assistantMessageID: "msg_step" }),
    ]);

    const events: CompletionEvent[] = [];
    for await (const item of runCompletion(
      request({ stream: true, reasoning: { enabled: true, effort: "medium" } }),
      deps,
    )) {
      events.push(item);
    }

    // The step-scoped events come first; `finalise()` emits its own aggregated
    // pair later in the turn.
    const reasoningEnd = events.find(
      (item): item is Extract<CompletionEvent, { kind: "reasoning_end" }> => item.kind === "reasoning_end",
    );
    const textEnd = events.find(
      (item): item is Extract<CompletionEvent, { kind: "text_end" }> => item.kind === "text_end",
    );
    expect(reasoningEnd?.text).toBe("weighing");
    expect(reasoningEnd?.messageId).toBe("msg_step");
    expect(textEnd?.text).toBe("answer");
    expect(textEnd?.messageId).toBe("msg_step");
  });

  it("carries the assistant id on the consolidated frame when a turn only sent deltas", async () => {
    // No `session.text.ended` frame: `finalise()`'s consolidated `text_end` is the
    // only one the turn emits, so without the id a streamed surface could never
    // obtain the identifier the buffered aggregate reads from `end`.
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_only_deltas", agent: "build" }),
      event("session.text.delta", { assistantMessageID: "msg_only_deltas", ordinal: 0, delta: "just deltas" }),
      event("session.step.ended", {
        assistantMessageID: "msg_only_deltas",
        finish: "stop",
        tokens: { input: 3, output: 2, reasoning: 0, cache: { read: 0, write: 0 } },
      }),
      event("session.execution.succeeded", { assistantMessageID: "msg_only_deltas" }),
    ]);

    const events: CompletionEvent[] = [];
    for await (const item of runCompletion(request({ stream: true }), deps)) {
      events.push(item);
    }

    const textEnds = events.filter(
      (item): item is Extract<CompletionEvent, { kind: "text_end" }> => item.kind === "text_end",
    );
    expect(textEnds).toHaveLength(1);
    expect(textEnds[0]?.text).toBe("just deltas");
    expect(textEnds[0]?.messageId).toBe("msg_only_deltas");

    const end = events.find(
      (item): item is Extract<CompletionEvent, { kind: "end" }> => item.kind === "end",
    );
    expect(end?.messageId).toBe("msg_only_deltas");
  });

  it("reuses a sticky session for the next turn and only sends the new message", async () => {
    const { deps, promptCalls, createSessionCalls } = harness(() => simpleTurn("Hi there"));

    await collectCompletion(request({ conversationKey: "conv-1", messages: [{ role: "user", text: "Hello" }] }), deps);
    await collectCompletion(
      request({
        conversationKey: "conv-1",
        messages: [
          { role: "user", text: "Hello" },
          { role: "assistant", text: "Hi there" },
          { role: "user", text: "How are you?" },
        ],
      }),
      deps,
    );

    expect(createSessionCalls).toHaveLength(1);
    expect(promptCalls).toHaveLength(2);
    expect(promptCalls[1]?.text).not.toContain("Hello");
    expect(promptCalls[1]?.text).toContain("How are you?");
  });

  it("drops attachments that exceed the combined budget instead of forwarding them", async () => {
    const big = "A".repeat(400); // ~300 decoded bytes
    const messages: InternalRequest["messages"] = [
      {
        role: "user",
        text: "two files",
        attachments: [
          { data: big, mime: "image/png", kind: "image", name: "a.png", size: 300 },
          { data: big, mime: "image/png", kind: "image", name: "b.png", size: 300 },
        ],
      },
    ];

    const tight = harness(() => simpleTurn("ok"), { maxAttachmentBytes: 350 });
    await collectCompletion(request({ model: "opencode/deepseek-v4.1-flash-free", messages }), tight.deps);

    const files = tight.promptCalls[0]?.files as Array<{ uri: string }> | undefined;
    expect(files).toHaveLength(1);
    expect(files?.[0]?.uri).toBe(`data:image/png;base64,${big}`);
    expect(tight.promptCalls[0]?.text).toContain("attachments omitted: b.png");
    // The omitted payload must never be forwarded, not even in a placeholder.
    expect(JSON.stringify(files)).not.toContain("b.png");
  });

  it("releases the session slot when a request times out", async () => {
    const { deps, sessions } = harness(
      (_sessionId, call) =>
        call === 0
          ? simpleTurn("Hi there")
          : [event("session.step.started", { assistantMessageID: "msg_a1" })],
      { upstreamRequestTimeoutMs: 400, upstreamFirstTokenTimeoutMs: 400 },
    );

    // Turn 1 commits a sticky record; turn 2 reuses it and then hangs.
    const first = await collectCompletion(
      request({ conversationKey: "timeout-conv", messages: [{ role: "user", text: "Hello" }] }),
      deps,
    );
    expect(sessions.list()).toHaveLength(1);

    const started = Date.now();
    await expect(
      collectCompletion(
        request({
          conversationKey: "timeout-conv",
          messages: [
            { role: "user", text: "Hello" },
            { role: "assistant", text: "Hi there" },
            { role: "user", text: "hang" },
          ],
        }),
        deps,
      ),
    ).rejects.toMatchObject({ status: 504 });
    expect(Date.now() - started).toBeLessThan(10_000);
    expect(first.finishReason).toBe("stop");

    // After the failed turn the record must be gone, not merely unlocked: the
    // session answered nothing, so it must not be reused. (`[].every(...)` was
    // true whether the record was unlocked or thrown away.)
    expect(sessions.list()).toHaveLength(0);
    const next = sessions.acquire({
      key: "timeout-conv",
      model: "opencode/seaglass-alpha-free",
      agent: "build",
      messages: [{ role: "user", text: "Hello" }],
      toolsHash: "none",
      permissionProfile: "default",
    });
    expect(next.reason).not.toBe("session-busy");
  });

  it("interrupts the upstream turn once the agent step budget is exhausted", async () => {
    // `OPENCODE_AGENT_MAX_STEPS` is documented as an enforced safety valve, so
    // the budget must stop the turn *and* release the session slot.
    const { deps, sessions, interruptCalls } = harness(
      () => [
        event("session.step.started", { assistantMessageID: "msg_a1" }),
        event("session.step.started", { assistantMessageID: "msg_a2" }),
        // A third step would only arrive if the orchestrator kept consuming; the
        // budget must have ended the turn before this point.
        event("session.step.started", { assistantMessageID: "msg_a3" }),
        event("session.execution.succeeded", { assistantMessageID: "msg_a3" }),
      ],
      { agentMaxSteps: 1, upstreamRequestTimeoutMs: 5_000, upstreamFirstTokenTimeoutMs: 5_000 },
    );

    // Seed the record the turn reuses, so the released slot is observable.
    sessions.commit("steps-conv", "ses_test", {
      model: "opencode/seaglass-alpha-free",
      agent: "build",
      messages: [],
      toolsHash: "none",
      permissionProfile: "default",
    });

    const events: CompletionEvent[] = [];
    for await (const item of runCompletion(
      request({ conversationKey: "steps-conv", messages: [{ role: "user", text: "Hello" }] }),
      deps,
    )) {
      events.push(item);
    }

    expect(interruptCalls).toEqual(["ses_test"]);
    expect(events.some((item) => item.kind === "text_delta")).toBe(false);
    expect(events.some((item) => item.kind === "error")).toBe(false);
    expect(events.at(-1)?.kind).toBe("end");
    // The turn ended through `finalise()`, which commits the record instead of
    // leaving it `busy`.
    expect(sessions.list()).toHaveLength(1);
    expect(sessions.list()[0]?.busy).toBe(false);
  });
});

describe("session permission profiles", () => {
  const MESSAGES: InternalRequest["messages"] = [{ role: "user", text: "Hello" }];
  const FOLLOW_UP: InternalRequest["messages"] = [
    { role: "user", text: "Hello" },
    { role: "assistant", text: "Hi there" },
    { role: "user", text: "How are you?" },
  ];

  it("does not hand an unrestricted session to a turn that needs the deny rules", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("Hi there"));

    // Turn 1 declares no tools, so its session has no deny rules. Turn 2 declares
    // tools and must not inherit it: the session would keep its permissive
    // permissions and the model could reach for its own shell and web tools.
    await collectCompletion(request({ conversationKey: "profile-conv", messages: MESSAGES }), deps);
    await collectCompletion(request({ conversationKey: "profile-conv", tools: [WEATHER], messages: FOLLOW_UP }), deps);

    expect(createSessionCalls).toHaveLength(2);
    expect(capturedPermissions(createSessionCalls, 0)).toBeUndefined();
    expect(capturedPermissions(createSessionCalls, 1)).toHaveLength(BRIDGE_DENIED_ACTIONS.length);
  });

  it("does not hand a deny-listed session to a later tool-less turn", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("Hi there"));

    await collectCompletion(request({ conversationKey: "profile-conv", tools: [WEATHER], messages: MESSAGES }), deps);
    await collectCompletion(request({ conversationKey: "profile-conv", messages: FOLLOW_UP }), deps);

    expect(createSessionCalls).toHaveLength(2);
    expect(capturedPermissions(createSessionCalls, 0)).toHaveLength(BRIDGE_DENIED_ACTIONS.length);
    expect(capturedPermissions(createSessionCalls, 1)).toBeUndefined();
  });

  it("still reuses a session created for the same tools and permission profile", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("Hi there"));

    await collectCompletion(request({ conversationKey: "profile-conv", tools: [WEATHER], messages: MESSAGES }), deps);
    await collectCompletion(request({ conversationKey: "profile-conv", tools: [WEATHER], messages: FOLLOW_UP }), deps);

    expect(createSessionCalls).toHaveLength(1);
  });

  it("does not share one x-conversation-id between two different tool sets", async () => {
    const other: ToolDefinition = { name: "search", description: "search", parameters: { type: "object" } };
    const { deps, createSessionCalls } = harness(() => simpleTurn("Hi there"));

    // Same explicit key and the same conversation prefix, so only the tool
    // fingerprint can keep the two turns apart.
    await collectCompletion(request({ conversationKey: "shared-conv", tools: [WEATHER], messages: MESSAGES }), deps);
    await collectCompletion(request({ conversationKey: "shared-conv", tools: [other], messages: FOLLOW_UP }), deps);

    expect(createSessionCalls).toHaveLength(2);
  });
});

describe("bridge prompt and enforcement", () => {
  it("never names a built-in tool the deny list does not cover", () => {
    const instructions = createToolBridge([WEATHER]).instructions;
    const sentence = /Never call ([\s\S]+?) or\s+any other built-in tool/.exec(instructions);
    expect(sentence).not.toBeNull();

    const denied: readonly string[] = BRIDGE_DENIED_ACTIONS;
    const named = (sentence?.[1] ?? "")
      .split(/[,\s]+/)
      .map((name) => name.trim())
      .filter((name) => name.length > 0);
    expect(named.length).toBeGreaterThan(0);
    for (const name of named) expect(denied).toContain(name);

    // The prompt must not promise file-read containment the deny rules cannot
    // enforce: `read` (and the unenforced `glob`/`grep`) is not denied.
    expect(instructions).not.toContain("no file access");
    expect(instructions).toContain("no shell");
  });
});

describe("tool_choice that requires a tool", () => {
  it("rejects required with no declared tools before contacting the upstream", async () => {
    const { deps, createSessionCalls, promptCalls } = harness(() => simpleTurn("ok"));

    await expect(collectCompletion(request({ toolChoice: "required" }), deps)).rejects.toMatchObject({
      status: 400,
      code: "invalid_request",
      param: "tool_choice",
    });

    expect(createSessionCalls).toHaveLength(0);
    expect(promptCalls).toHaveLength(0);
  });

  it("rejects a named tool_choice with an empty tools array on the Anthropic surface", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("ok"));

    // `{type:"any"}` and `{type:"tool"}` both map onto these internal values, so
    // the check covers `/v1/messages` as well as `/v1/chat/completions`.
    await expect(
      collectCompletion(
        request({ surface: "anthropic.messages", tools: [], toolChoice: { name: "lookup" } }),
        deps,
      ),
    ).rejects.toMatchObject({ status: 400, code: "invalid_request", param: "tool_choice" });

    expect(createSessionCalls).toHaveLength(0);
  });

  it("fails a streaming turn before the first event instead of opening a stream", async () => {
    const { deps } = harness(() => simpleTurn("ok"));
    const events: CompletionEvent[] = [];

    await expect(
      (async () => {
        for await (const item of runCompletion(request({ stream: true, toolChoice: "required" }), deps)) {
          events.push(item);
        }
      })(),
    ).rejects.toMatchObject({ status: 400, code: "invalid_request" });

    expect(events).toHaveLength(0);
  });

  it("still accepts a tool_choice that requires a declared tool", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("ok"));
    await collectCompletion(request({ tools: [WEATHER], toolChoice: "required" }), deps);
    expect(createSessionCalls).toHaveLength(1);
  });
});

/**
 * Turn scoping (proposal P2).
 *
 * The per-session subscription opens before `prompt()`, and a turn this gateway
 * interrupted keeps its record committed for reuse while its terminal frames are
 * still in flight. A frame from the previous turn must therefore not be able to
 * end the next one: without the scope check it finalised the new turn with no
 * output and reported an empty answer as a normal `stop`.
 */
describe("turn-scoped event handling", () => {
  /** An envelope the upstream created at `createdAt` (epoch milliseconds). */
  function stamped(type: string, createdAt: number, data: Record<string, unknown> = {}): OpencodeEvent {
    return { id: `evt_${type}_${createdAt}`, type, created: createdAt, data: { sessionID: "ses_test", ...data } };
  }

  /** A stamp no turn running now can have produced. */
  const BEFORE_THIS_TURN = 1_700_000_000_000;

  it("ignores a terminal frame the previous turn left in flight", async () => {
    const { deps, sessions, promptCalls } = harness((_sessionId, call) =>
      call === 0
        ? simpleTurn("First")
        : [
            stamped("session.idle", BEFORE_THIS_TURN, { outcome: "success" }),
            ...simpleTurn("Second"),
          ],
    );

    const first = await collectCompletion(request(), deps);
    expect(first.text).toBe("First");
    expect(sessions.size()).toBe(1);

    const second = await collectCompletion(request(), deps);
    expect(promptCalls[1]?.sessionId).toBe("ses_test");
    expect(second.text).toBe("Second");
    expect(second.finishReason).toBe("stop");
  });

  it("keeps every step of a multi-step turn, whose assistant message id changes", async () => {
    // One agent turn spans one assistant message per step, so an id change is
    // normal: scoping a turn by `data.assistantMessageID` would drop the later
    // steps of every tool-using turn.
    const { deps } = harness((_sessionId, call) =>
      call === 0
        ? simpleTurn("First")
        : [
            event("session.step.started", {
              assistantMessageID: "msg_s1",
              agent: "build",
              model: { providerID: "opencode", id: "seaglass-alpha-free" },
              started: 0,
            }),
            event("session.step.ended", { assistantMessageID: "msg_s1", finish: "tool-calls" }),
            event("session.step.started", {
              assistantMessageID: "msg_s2",
              agent: "build",
              model: { providerID: "opencode", id: "seaglass-alpha-free" },
              started: 0,
            }),
            event("session.text.delta", { assistantMessageID: "msg_s2", ordinal: 0, delta: "Second" }),
            event("session.step.ended", { assistantMessageID: "msg_s2", finish: "stop" }),
            event("session.execution.succeeded", { assistantMessageID: "msg_s2" }),
          ],
    );

    await collectCompletion(request(), deps);
    const second = await collectCompletion(request(), deps);
    expect(second.text).toBe("Second");
    expect(second.finishReason).toBe("stop");
  });

  it("counts a dropped pre-turn frame as stale", async () => {
    const { deps, metrics } = harness((_sessionId, call) =>
      call === 0
        ? simpleTurn("First")
        : [stamped("session.execution.succeeded", BEFORE_THIS_TURN), ...simpleTurn("Second")],
    );

    await collectCompletion(request(), deps);
    await collectCompletion(request(), deps);

    const series = await metricSeries(metrics, "opencode_api_event_frames_dropped_total");
    expect(series.some((entry) => matches(entry.labels, { reason: "stale" }) && entry.value >= 1)).toBe(true);
  });

  it("never treats a seconds-based stamp as a pre-turn stamp", async () => {
    // `created` is optional and unverified: a seconds-based value is smaller than
    // every epoch-millisecond turn floor, so using it for ordering would drop
    // every frame of the turn. Only recognisable epoch-millisecond stamps order.
    const { deps } = harness((_sessionId, call) =>
      call === 0
        ? simpleTurn("First")
        : [
            stamped("session.step.started", 1_700_000_000, {
              assistantMessageID: "msg_b1",
              agent: "build",
              model: { providerID: "opencode", id: "seaglass-alpha-free" },
              started: 0,
            }),
            stamped("session.text.delta", 1_700_000_000, {
              assistantMessageID: "msg_b1",
              ordinal: 0,
              delta: "Second",
            }),
            event("session.step.ended", { assistantMessageID: "msg_b1", finish: "stop" }),
            event("session.execution.succeeded", { assistantMessageID: "msg_b1" }),
          ],
    );

    await collectCompletion(request(), deps);
    const second = await collectCompletion(request(), deps);
    expect(second.text).toBe("Second");
    expect(second.finishReason).toBe("stop");
  });

  it("does not let an unorderable leftover terminal frame end the next turn", async () => {
    // The stale check can only order a frame whose `created` is recognisably epoch
    // milliseconds, and it deliberately fails open otherwise (the test above).
    // A previous turn's terminal frame can therefore arrive with no usable stamp;
    // because an interrupted turn keeps its record committed for reuse, that frame
    // reaches the next turn of the same session. Accepting it finalised the turn
    // with empty text and `finishReason: "cancelled"` — a wrong answer reported as
    // a success. A terminal frame is held until a frame that can only belong to a
    // running turn (`session.step.started`, here) proves the turn has started.
    const { deps } = harness((_sessionId, call) =>
      call === 0
        ? simpleTurn("First")
        : [
            event("session.execution.interrupted", { assistantMessageID: "msg_a1" }),
            ...simpleTurn("Second"),
          ],
    );

    const first = await collectCompletion(request(), deps);
    expect(first.text).toBe("First");
    expect(first.finishReason).toBe("stop");

    const second = await collectCompletion(request(), deps);
    expect(second.text).toBe("Second");
    expect(second.finishReason).toBe("stop");
  });

  it("still ends a turn whose only frame is a terminal one", async () => {
    // The hold must not strand a legitimate terminal frame. `session.step.ended`
    // is not held at all, so a turn that ends with a terminal step is unaffected —
    // and the terminal frame that follows it is released by that step frame.
    const { deps } = harness(() => [
      event("session.step.started", {
        assistantMessageID: "msg_t1",
        agent: "build",
        model: { providerID: "opencode", id: "seaglass-alpha-free" },
        started: 0,
      }),
      event("session.execution.succeeded", { assistantMessageID: "msg_t1" }),
    ]);

    const turn = await collectCompletion(request(), deps);
    expect(turn.finishReason).toBe("stop");
  });
});

describe("audit pass 2026-12-08", () => {
  const DOCUMENT = {
    data: Buffer.from("%PDF-1.4 fake").toString("base64"),
    mime: "application/pdf",
    kind: "document" as const,
    name: "report.pdf",
  };

  it("forwards a PDF attachment instead of rejecting the model as pdf-blind", async () => {
    // `capabilities.input` only lists text/image/audio/video, so gating a
    // `document` on the modality string "pdf" rejected every PDF with
    // `400 unsupported_modality` before a session existed.
    const { deps, promptCalls } = harness(() => simpleTurn("read"));
    const result = await collectCompletion(
      request({ messages: [{ role: "user", text: "summarise", attachments: [DOCUMENT] }] }),
      deps,
    );

    expect(result.text).toBe("read");
    const files = (promptCalls[0]?.files ?? []) as Array<{ uri: string; name?: string }>;
    expect(files).toHaveLength(1);
    expect(files[0]?.name).toBe("report.pdf");
    expect(files[0]?.uri.startsWith("data:application/pdf;base64,")).toBe(true);
  });

  it("reports the agent step budget as a non-stop finish reason", async () => {
    // A budget cut-off used to be recorded and returned as a normal `stop`, so a
    // truncated answer looked complete to the client, the metrics and the cache.
    const { deps } = harness(
      () => [
        event("session.step.started", { assistantMessageID: "msg_s1", agent: "build" }),
        event("session.text.delta", { assistantMessageID: "msg_s1", ordinal: 0, delta: "partial" }),
        event("session.step.ended", { assistantMessageID: "msg_s1", finish: "tool-calls" }),
        event("session.step.started", { assistantMessageID: "msg_s2", agent: "build" }),
        event("session.text.delta", { assistantMessageID: "msg_s2", ordinal: 0, delta: "more" }),
        event("session.step.ended", { assistantMessageID: "msg_s2", finish: "stop" }),
        event("session.execution.succeeded", { assistantMessageID: "msg_s2" }),
      ],
      { agentMaxSteps: 1 },
    );

    const result = await collectCompletion(request(), deps);
    expect(result.finishReason).toBe("length");
    expect(result.text).toBe("partial");
  });

  it("reconciles each step's consolidated text against that step's deltas", async () => {
    // `session.text.ended` is step-scoped, so two delta-less steps must not be
    // spliced as if the second snapshot were cumulative: the turn is "ab"+"cdefg",
    // never "ab"+"efg".
    const turn = () => [
      event("session.step.started", { assistantMessageID: "msg_s1", agent: "build" }),
      event("session.text.ended", { assistantMessageID: "msg_s1", ordinal: 0, text: "ab" }),
      event("session.step.ended", { assistantMessageID: "msg_s1", finish: "tool-calls" }),
      event("session.step.started", { assistantMessageID: "msg_s2", agent: "build" }),
      event("session.text.ended", { assistantMessageID: "msg_s2", ordinal: 0, text: "cdefg" }),
      event("session.step.ended", { assistantMessageID: "msg_s2", finish: "stop" }),
      event("session.execution.succeeded", { assistantMessageID: "msg_s2" }),
    ];

    const collected = await collectCompletion(request(), harness(turn).deps);
    expect(collected.text).toBe("abcdefg");

    const deltas: string[] = [];
    const snapshots: string[] = [];
    for await (const item of runCompletion(request({ stream: true }), harness(turn).deps)) {
      if (item.kind === "text_delta") deltas.push(item.text);
      if (item.kind === "text_end") snapshots.push(item.text);
    }
    expect(deltas.join("")).toBe("abcdefg");
    // Every `text_end` is the turn text produced so far, so a consumer that
    // adopts a longer snapshot never rewrites what it already streamed.
    expect(snapshots.at(-1)).toBe("abcdefg");
    expect(snapshots.every((snapshot) => "abcdefg".startsWith(snapshot))).toBe(true);
  });

  it("keeps the second consolidated tool call of one turn", async () => {
    // The duplicate guard was turn-scoped (`bridgedToolCalls === 0`) while the
    // frame is step-scoped, so a later step's envelope was parsed, discarded and
    // stripped from the text: the call vanished silently.
    const weather = `${TOOL_CALL_OPEN}{"name":"get_weather","arguments":{"city":"Hanoi"}}${TOOL_CALL_CLOSE}`;
    const clock = `${TOOL_CALL_OPEN}{"name":"get_time","arguments":{"zone":"ICT"}}${TOOL_CALL_CLOSE}`;
    const tools: ToolDefinition[] = [
      { name: "get_weather", description: "weather", parameters: { type: "object" } },
      { name: "get_time", description: "time", parameters: { type: "object" } },
    ];
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_s1", agent: "build" }),
      event("session.text.ended", { assistantMessageID: "msg_s1", ordinal: 0, text: weather }),
      event("session.step.ended", { assistantMessageID: "msg_s1", finish: "tool-calls" }),
      event("session.step.started", { assistantMessageID: "msg_s2", agent: "build" }),
      event("session.text.ended", { assistantMessageID: "msg_s2", ordinal: 0, text: clock }),
      event("session.step.ended", { assistantMessageID: "msg_s2", finish: "stop" }),
      event("session.execution.succeeded", { assistantMessageID: "msg_s2" }),
    ]);

    const result = await collectCompletion(request({ tools, toolChoice: "auto" }), deps);
    expect(result.calls.map((call) => call.name)).toEqual(["get_weather", "get_time"]);
    expect(result.finishReason).toBe("tool_calls");
  });

  it("never sends the implicit default variant upstream", async () => {
    const { deps, createSessionCalls } = harness(() => simpleTurn("ok"));
    await collectCompletion(request({ model: "opencode/seaglass-alpha-free#default" }), deps);
    const model = createSessionCalls[0]?.["model"] as { variant?: string } | undefined;
    expect(model?.variant).toBeUndefined();
  });

  it("sums the provider cost of every step onto the terminal event", async () => {
    const { deps } = harness(() => [
      event("session.step.started", { assistantMessageID: "msg_s1", agent: "build" }),
      event("session.text.delta", { assistantMessageID: "msg_s1", ordinal: 0, delta: "one" }),
      event("session.step.ended", { assistantMessageID: "msg_s1", finish: "tool-calls", cost: 0.0012 }),
      event("session.step.started", { assistantMessageID: "msg_s2", agent: "build" }),
      event("session.text.delta", { assistantMessageID: "msg_s2", ordinal: 0, delta: "two" }),
      event("session.step.ended", { assistantMessageID: "msg_s2", finish: "stop", cost: 0.002 }),
      event("session.execution.succeeded", { assistantMessageID: "msg_s2" }),
    ]);

    const result = await collectCompletion(request(), deps);
    expect(result.cost).toBeCloseTo(0.0032, 6);
  });
});
