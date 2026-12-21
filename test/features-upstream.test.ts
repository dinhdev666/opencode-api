/**
 * Tests for the remaining upstream audit features:
 * F-03 event-stream reconciliation, F-04 model health, F-06 turn cancellation
 * helpers and I-16 the shared completion-event aggregator.
 */
import { describe, expect, it } from "vitest";
import { TOOL_CALL_CLOSE, TOOL_CALL_OPEN } from "../src/adapter/common/tools.js";
import { ApiError } from "../src/errors.js";
import { createLogger } from "../src/logger.js";
import { createMetrics } from "../src/metrics/registry.js";
import type { CompletionEvent, InternalRequest, ToolDefinition } from "../src/types/internal.js";
import type {
  OpencodeAssistantMessage,
  OpencodeEvent,
  OpencodeMessage,
} from "../src/types/opencode.js";
import type { OpencodeClient } from "../src/upstream/client.js";
import {
  aggregateCompletionEvents,
  collectCompletion,
  createCompletionAggregator,
  runCompletion,
  type CompletionDeps,
} from "../src/upstream/completion.js";
import type { EventHub, EventListener } from "../src/upstream/events.js";
import { DEFAULT_MODEL_COOLDOWN_MS, ModelHealthRegistry } from "../src/upstream/health.js";
import { ModelRegistry } from "../src/upstream/models.js";
import { SessionStore } from "../src/upstream/sessions.js";
import { TurnRegistry } from "../src/upstream/turns.js";
import { aggregate, defaultModels, testConfig } from "./helpers/context.js";

const PRIMARY = "opencode/seaglass-alpha-free";
const FALLBACK = "opencode/big-pickle";
const SECOND_FALLBACK = "opencode/hy4-flash-free";
const WEATHER: ToolDefinition = { name: "get_weather", description: "weather", parameters: { type: "object" } };

function request(overrides: Partial<InternalRequest> = {}): InternalRequest {
  return {
    surface: "openai.chat",
    model: PRIMARY,
    messages: [{ role: "user", text: "Hello" }],
    stream: false,
    tools: [],
    ...overrides,
  };
}

function eventFor(sessionId: string, type: string, data: Record<string, unknown> = {}): OpencodeEvent {
  return { id: `evt_${type}`, type, data: { sessionID: sessionId, ...data } };
}

function successfulTurn(sessionId: string, modelId: string, text: string): OpencodeEvent[] {
  const messageId = `msg_${modelId}`;
  return [
    eventFor(sessionId, "session.step.started", {
      assistantMessageID: messageId,
      model: { providerID: "opencode", id: modelId },
    }),
    eventFor(sessionId, "session.text.delta", { assistantMessageID: messageId, ordinal: 0, delta: text }),
    eventFor(sessionId, "session.step.ended", {
      assistantMessageID: messageId,
      finish: "stop",
      tokens: { input: 10, output: 2, reasoning: 0, cache: { read: 0, write: 0 } },
    }),
    eventFor(sessionId, "session.execution.succeeded", { assistantMessageID: messageId }),
  ];
}

interface PromptContext {
  sessionId: string;
  modelId: string;
  call: number;
}

interface HarnessOptions {
  config?: Parameters<typeof testConfig>[0];
  clock?: { now: number };
  prompt?: (context: PromptContext) => OpencodeEvent[] | Promise<OpencodeEvent[]>;
  getMessages?: (
    sessionId: string,
    options?: { timeoutMs?: number; signal?: AbortSignal },
  ) => Promise<OpencodeMessage[]>;
  /** Fire the hub's reconnect listener this long after prompt frames are queued. */
  reconnectAfterMs?: number;
}

function harness(options: HarnessOptions = {}) {
  const config = testConfig({ modelCacheTtlMs: 60_000, ...options.config });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });
  const clock = options.clock ?? { now: 1_000_000 };
  const listeners = new Map<string, Set<EventListener>>();
  const reconnectListeners = new Set<() => void>();
  const sessionModels = new Map<string, string>();
  const createdModels: string[] = [];
  const promptModels: string[] = [];
  const interruptCalls: string[] = [];
  const deletedSessions: string[] = [];
  let sessionCall = 0;
  let promptCall = 0;

  function emitTo(sessionId: string, event: OpencodeEvent): void {
    for (const listener of listeners.get(sessionId) ?? []) listener(event);
  }

  function fireReconnect(): void {
    for (const listener of [...reconnectListeners]) listener();
  }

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
    onReconnect(listener: () => void) {
      reconnectListeners.add(listener);
      return () => {
        reconnectListeners.delete(listener);
      };
    },
  } as unknown as EventHub;

  const client = {
    listModels: async () => defaultModels(),
    listProviders: async () => [],
    listAgents: async () => [{ id: "build", name: "Build", mode: "primary", hidden: false, request: {} }],
    createSession: async (payload: { model: { id: string } }) => {
      const id = `ses_${sessionCall}`;
      sessionCall += 1;
      createdModels.push(payload.model.id);
      sessionModels.set(id, payload.model.id);
      return { id };
    },
    prompt: async (sessionId: string) => {
      const call = promptCall;
      promptCall += 1;
      const modelId = sessionModels.get(sessionId) ?? "";
      promptModels.push(modelId);
      const scripted = options.prompt === undefined ? [] : await options.prompt({ sessionId, modelId, call });
      queueMicrotask(() => {
        for (const item of scripted) emitTo(sessionId, item);
        if (options.reconnectAfterMs !== undefined) {
          setTimeout(fireReconnect, options.reconnectAfterMs);
        }
      });
      return { id: "msg_user" };
    },
    interrupt: async (sessionId: string) => {
      interruptCalls.push(sessionId);
    },
    deleteSession: async (sessionId: string) => {
      deletedSessions.push(sessionId);
    },
    getMessages: async (
      sessionId: string,
      requestOptions?: { timeoutMs?: number; signal?: AbortSignal },
    ): Promise<OpencodeMessage[]> => {
      if (options.getMessages === undefined) return [];
      return await options.getMessages(sessionId, requestOptions);
    },
  };

  const models = new ModelRegistry(client as unknown as OpencodeClient, config, log, {
    now: () => clock.now,
  });
  const sessions = new SessionStore(config, log, metrics);
  const deps: CompletionDeps = {
    client: client as unknown as OpencodeClient,
    events,
    models,
    sessions,
    config,
    log,
    metrics,
  };

  return {
    deps,
    config,
    models,
    sessions,
    clock,
    createdModels,
    promptModels,
    interruptCalls,
    deletedSessions,
    fireReconnect,
  };
}

function terminalMessage(overrides: Partial<OpencodeAssistantMessage> = {}): OpencodeAssistantMessage {
  const now = Date.now();
  return {
    id: "msg_a1",
    type: "assistant",
    time: { created: now, completed: now },
    agent: "build",
    model: { providerID: "opencode", id: "seaglass-alpha-free" },
    content: [],
    finish: "stop",
    ...overrides,
  };
}

describe("F-03 event-stream gap reconciliation", () => {
  it("recovers unseen text, reasoning, usage and finish from a terminal assistant message", async () => {
    const item = harness({
      config: {
        eventGraceMs: 20,
        upstreamRequestTimeoutMs: 30_000,
        upstreamFirstTokenTimeoutMs: 30_000,
      },
      reconnectAfterMs: 25,
      prompt: ({ sessionId }) => [
        eventFor(sessionId, "session.step.started", { assistantMessageID: "msg_a1" }),
        eventFor(sessionId, "session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" }),
      ],
      getMessages: async () => [
        { id: "msg_user", type: "user", time: { created: Date.now() }, text: "Hello" },
        terminalMessage({
          content: [
            { type: "reasoning", text: "full reasoning" },
            { type: "text", text: "partial and recovered" },
          ],
          tokens: { input: 10, output: 5, reasoning: 2, cache: { read: 1, write: 0 } },
          cost: 0.25,
        }),
      ],
    });

    const result = await collectCompletion(request({ reasoning: { enabled: true, effort: "high" } }), item.deps);

    expect(result.text).toBe("partial and recovered");
    expect(result.reasoning).toBe("full reasoning");
    expect(result.finishReason).toBe("stop");
    expect(result.messageId).toBe("msg_a1");
    expect(result.usage).toMatchObject({
      inputTokens: 10,
      outputTokens: 5,
      reasoningTokens: 2,
      cacheReadTokens: 1,
      cacheWriteTokens: 0,
      totalTokens: 17,
    });
    expect(result.cost).toBe(0.25);
    expect(item.interruptCalls).toEqual([]);
    expect(item.sessions.list()).toHaveLength(1);
    expect(item.sessions.list()[0]?.busy).toBe(false);
  });

  it("recovers a bridged tool call and emits normal final events on the streamed path", async () => {
    const raw = `Working ${TOOL_CALL_OPEN}{"name":"get_weather","arguments":{"city":"Paris"}}${TOOL_CALL_CLOSE}`;
    const item = harness({
      config: {
        eventGraceMs: 20,
        upstreamRequestTimeoutMs: 30_000,
        upstreamFirstTokenTimeoutMs: 30_000,
      },
      reconnectAfterMs: 25,
      prompt: ({ sessionId }) => [
        eventFor(sessionId, "session.step.started", { assistantMessageID: "msg_tool" }),
        eventFor(sessionId, "session.text.delta", { assistantMessageID: "msg_tool", ordinal: 0, delta: "Working" }),
      ],
      getMessages: async () => [
        terminalMessage({
          id: "msg_tool",
          content: [{ type: "text", text: raw }],
          finish: "tool-calls",
          tokens: { input: 8, output: 4, reasoning: 0, cache: { read: 0, write: 0 } },
        }),
      ],
    });

    const events: CompletionEvent[] = [];
    for await (const event of runCompletion(request({ stream: true, tools: [WEATHER] }), item.deps)) {
      events.push(event);
    }

    const calls = events.flatMap((event) => (event.kind === "tool_calls" ? event.calls : []));
    expect(calls).toHaveLength(1);
    expect(calls[0]).toMatchObject({ name: "get_weather" });
    expect(JSON.parse(calls[0]?.arguments ?? "{}")).toEqual({ city: "Paris" });
    const visible = events
      .filter((event): event is Extract<CompletionEvent, { kind: "text_delta" }> => event.kind === "text_delta")
      .map((event) => event.text)
      .join("");
    expect(visible.trim()).toBe("Working");
    expect(visible).not.toContain("[[OPENCODE_TOOL_CALL]]");
    const terminal = events.at(-1);
    expect(terminal?.kind).toBe("end");
    if (terminal?.kind === "end") {
      expect(terminal.finishReason).toBe("tool_calls");
      expect(terminal.messageId).toBe("msg_tool");
    }
    expect(item.interruptCalls).toEqual([]);
    expect(item.sessions.list()).toHaveLength(1);
  });

  it("attributes a terminal message by a sane epoch created timestamp when its id was not streamed", async () => {
    const item = harness({
      config: {
        eventGraceMs: 20,
        upstreamRequestTimeoutMs: 30_000,
        upstreamFirstTokenTimeoutMs: 30_000,
      },
      reconnectAfterMs: 25,
      prompt: ({ sessionId }) => [
        eventFor(sessionId, "session.step.started", { assistantMessageID: "msg_seen" }),
        eventFor(sessionId, "session.text.delta", { assistantMessageID: "msg_seen", ordinal: 0, delta: "partial" }),
      ],
      getMessages: async () => [
        terminalMessage({
          id: "msg_final",
          time: { created: Date.now(), completed: Date.now() },
          content: [{ type: "text", text: "partial and final" }],
        }),
      ],
    });

    const result = await collectCompletion(request(), item.deps);

    expect(result.text).toBe("partial and final");
    expect(result.messageId).toBe("msg_final");
    expect(result.finishReason).toBe("stop");
    expect(item.interruptCalls).toEqual([]);
    expect(item.sessions.list()).toHaveLength(1);
  });

  it("keeps the interrupt and event_stream_lost fallback when the message is not provably terminal", async () => {
    const item = harness({
      config: { eventGraceMs: 20, upstreamRequestTimeoutMs: 500, upstreamFirstTokenTimeoutMs: 30_000 },
      reconnectAfterMs: 25,
      prompt: ({ sessionId }) => [
        eventFor(sessionId, "session.step.started", { assistantMessageID: "msg_a1" }),
        eventFor(sessionId, "session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" }),
      ],
      getMessages: async () => [
        terminalMessage({
          content: [{ type: "text", text: "partial" }],
          time: { created: Date.now() },
          finish: undefined,
        }),
      ],
    });

    await expect(collectCompletion(request(), item.deps)).rejects.toMatchObject({
      status: 503,
      code: "event_stream_lost",
    });
    expect(item.interruptCalls).toHaveLength(1);
    expect(item.sessions.list()).toHaveLength(0);
  });

  it("falls back to event_stream_lost when getMessages rejects", async () => {
    const item = harness({
      config: { eventGraceMs: 20, upstreamRequestTimeoutMs: 500, upstreamFirstTokenTimeoutMs: 30_000 },
      reconnectAfterMs: 25,
      prompt: ({ sessionId }) => [
        eventFor(sessionId, "session.step.started", { assistantMessageID: "msg_a1" }),
        eventFor(sessionId, "session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" }),
      ],
      getMessages: async () => {
        throw new ApiError(503, "upstream_error", "messages unavailable", { code: "upstream_unavailable" });
      },
    });

    await expect(collectCompletion(request(), item.deps)).rejects.toMatchObject({
      status: 503,
      code: "event_stream_lost",
    });
    expect(item.interruptCalls).toHaveLength(1);
    expect(item.sessions.list()).toHaveLength(0);
  });

  it("does not trust a terminal message whose epoch timestamp predates this turn", async () => {
    const item = harness({
      config: { eventGraceMs: 20, upstreamRequestTimeoutMs: 500, upstreamFirstTokenTimeoutMs: 30_000 },
      reconnectAfterMs: 25,
      prompt: ({ sessionId }) => [
        eventFor(sessionId, "session.step.started", {}),
        eventFor(sessionId, "session.text.delta", { ordinal: 0, delta: "partial" }),
      ],
      getMessages: async () => [
        terminalMessage({
          id: "msg_old",
          time: { created: 1, completed: 2 },
          content: [{ type: "text", text: "partial" }],
        }),
      ],
    });

    await expect(collectCompletion(request(), item.deps)).rejects.toMatchObject({ code: "event_stream_lost" });
    expect(item.interruptCalls).toHaveLength(1);
  });

  it("bounds a hanging getMessages call and still fails with event_stream_lost", async () => {
    const item = harness({
      config: { eventGraceMs: 20, upstreamRequestTimeoutMs: 200, upstreamFirstTokenTimeoutMs: 30_000 },
      reconnectAfterMs: 25,
      prompt: ({ sessionId }) => [
        eventFor(sessionId, "session.step.started", { assistantMessageID: "msg_a1" }),
        eventFor(sessionId, "session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" }),
      ],
      getMessages: () => new Promise<OpencodeMessage[]>(() => undefined),
    });

    const startedAt = Date.now();
    await expect(collectCompletion(request(), item.deps)).rejects.toMatchObject({ code: "event_stream_lost" });
    expect(Date.now() - startedAt).toBeLessThan(1_500);
    expect(item.interruptCalls).toHaveLength(1);
  });
});

describe("F-04 per-model health and circuit breaker", () => {
  it("opens on a retryable failure for retryAfterMs and closes when the deterministic clock advances", () => {
    const item = harness({ clock: { now: 1_000_000 } });
    const failure = new ApiError(429, "rate_limit_error", "Free usage limit reached.", {
      code: "provider.free-limit",
      retryAfterMs: 60_000,
    });

    expect(item.models.recordModelFailure(PRIMARY, failure)).toBe(true);
    expect(item.models.isModelHealthy(PRIMARY)).toBe(false);
    const entry = item.models.modelHealth(PRIMARY);
    expect(entry).toMatchObject({
      model: PRIMARY,
      state: "open",
      healthy: false,
      consecutiveFailures: 1,
      failureCount: 1,
      lastFailureAt: 1_000_000,
      lastFailureCode: "provider.free-limit",
      lastFailureStatus: 429,
      cooldownUntil: 1_060_000,
      retryAfterMs: 60_000,
    });
    const snapshot = item.models.healthSnapshot();
    expect(snapshot.checkedAt).toBe(1_000_000);
    expect(snapshot.defaultCooldownMs).toBe(DEFAULT_MODEL_COOLDOWN_MS);
    expect(snapshot.entries).toContainEqual(entry);

    item.clock.now += 59_999;
    expect(item.models.isModelHealthy(PRIMARY)).toBe(false);
    expect(item.models.modelHealth(PRIMARY)?.retryAfterMs).toBe(1);

    item.clock.now += 1;
    expect(item.models.isModelHealthy(PRIMARY)).toBe(true);
    expect(item.models.modelHealth(PRIMARY)).toMatchObject({
      state: "closed",
      healthy: true,
      retryAfterMs: 0,
    });

    item.models.recordModelSuccess(PRIMARY);
    expect(item.models.modelHealth(PRIMARY)).toMatchObject({
      consecutiveFailures: 0,
      lastSuccessAt: 1_060_000,
      healthy: true,
    });
  });

  it("uses the default cooldown for 502/503 failures without a retry hint and ignores non-retryable errors", () => {
    const item = harness({ clock: { now: 5_000 } });
    expect(
      item.models.recordModelFailure(PRIMARY, new ApiError(503, "overloaded_error", "busy", { code: "overloaded_error" })),
    ).toBe(true);
    expect(item.models.modelHealth(PRIMARY)).toMatchObject({
      state: "open",
      cooldownUntil: 5_000 + DEFAULT_MODEL_COOLDOWN_MS,
      retryAfterMs: DEFAULT_MODEL_COOLDOWN_MS,
    });
    expect(item.models.recordModelFailure(PRIMARY, ApiError.badRequest("bad request"))).toBe(false);
    expect(item.models.recordModelFailure(PRIMARY, new ApiError(401, "authentication_error", "nope"))).toBe(false);
    expect(item.models.modelHealth(PRIMARY)?.failureCount).toBe(1);

    expect(
      item.models.recordModelFailure(FALLBACK, new ApiError(502, "upstream_error", "bad gateway", { code: "http_502" })),
    ).toBe(true);
    expect(item.models.isModelHealthy(FALLBACK)).toBe(false);
  });

  it("bounds the number of tracked models by evicting the least recently updated entry", () => {
    const clock = { now: 10_000 };
    const health = new ModelHealthRegistry({ now: () => clock.now, maxEntries: 2 });
    const failure = new ApiError(503, "overloaded_error", "busy", { code: "overloaded_error" });

    expect(health.recordFailure("model/a", failure)).toBe(true);
    expect(health.recordFailure("model/b", failure)).toBe(true);
    clock.now += 1;
    expect(health.recordFailure("model/a", failure)).toBe(true);
    clock.now += 1;
    expect(health.recordFailure("model/c", failure)).toBe(true);

    expect(health.snapshot().entries.map((entry) => entry.model)).toEqual(["model/a", "model/c"]);
    expect(health.isHealthy("model/b")).toBe(true);
  });

  it("prefers a healthy fallback over an unhealthy primary", async () => {
    const item = harness({
      config: { modelFallbacks: { [PRIMARY]: [FALLBACK] } },
      prompt: ({ sessionId, modelId }) => successfulTurn(sessionId, modelId, `answer from ${modelId}`),
    });
    item.models.recordModelFailure(
      PRIMARY,
      new ApiError(429, "rate_limit_error", "limited", { code: "provider.free-limit", retryAfterMs: 60_000 }),
    );

    const result = await collectCompletion(request(), item.deps);

    expect(result.text).toBe("answer from big-pickle");
    expect(result.model).toBe(FALLBACK);
    expect(result.fallbackFrom).toBe(PRIMARY);
    expect(result.fallbackAttempts).toBe(1);
    expect(item.createdModels).toEqual(["big-pickle"]);
    expect(item.promptModels).toEqual(["big-pickle"]);
  });

  it("skips an unhealthy fallback while another healthy fallback remains", async () => {
    const item = harness({
      config: { modelFallbacks: { [PRIMARY]: [FALLBACK, SECOND_FALLBACK] } },
      prompt: ({ sessionId, modelId }) => successfulTurn(sessionId, modelId, `answer from ${modelId}`),
    });
    item.models.recordModelFailure(
      FALLBACK,
      new ApiError(503, "overloaded_error", "busy", { code: "overloaded_error" }),
    );
    item.models.recordModelFailure(
      PRIMARY,
      new ApiError(429, "rate_limit_error", "limited", { code: "provider.free-limit", retryAfterMs: 60_000 }),
    );

    const result = await collectCompletion(request(), item.deps);

    expect(result.text).toBe("answer from hy4-flash-free");
    expect(result.model).toBe(SECOND_FALLBACK);
    expect(result.fallbackFrom).toBe(PRIMARY);
    expect(item.createdModels).toEqual(["hy4-flash-free"]);
  });

  it("records a real retryable failure and still attempts the primary when every candidate is unhealthy", async () => {
    let primaryAttempts = 0;
    const item = harness({
      config: { modelFallbacks: { [PRIMARY]: [FALLBACK] } },
      prompt: ({ sessionId, modelId }) => {
        if (modelId === "seaglass-alpha-free") {
          primaryAttempts += 1;
          if (primaryAttempts === 1) {
            throw new ApiError(429, "rate_limit_error", "limited", {
              code: "provider.free-limit",
              retryAfterMs: 5_000,
            });
          }
        }
        return successfulTurn(sessionId, modelId, `answer from ${modelId}`);
      },
    });

    const first = await collectCompletion(request(), item.deps);
    expect(first.model).toBe(FALLBACK);
    expect(first.fallbackFrom).toBe(PRIMARY);
    expect(first.fallbackAttempts).toBe(2);
    expect(item.createdModels).toEqual(["seaglass-alpha-free", "big-pickle"]);
    expect(item.models.modelHealth(PRIMARY)).toMatchObject({
      state: "open",
      lastFailureCode: "provider.free-limit",
      lastFailureStatus: 429,
      cooldownUntil: item.clock.now + 5_000,
    });

    item.models.recordModelFailure(
      FALLBACK,
      new ApiError(503, "overloaded_error", "busy", { code: "overloaded_error" }),
    );
    const second = await collectCompletion(request(), item.deps);
    expect(second.text).toBe("answer from seaglass-alpha-free");
    expect(second.model).toBe(PRIMARY);
    expect(item.createdModels).toEqual(["seaglass-alpha-free", "big-pickle", "seaglass-alpha-free"]);
    expect(item.models.modelHealth(PRIMARY)).toMatchObject({ state: "closed", healthy: true, consecutiveFailures: 0 });
  });
});

describe("F-06 TurnRegistry request-id helpers", () => {
  it("filters by requestId, finds a turn and cancels every matching turn idempotently", () => {
    const registry = new TurnRegistry();
    const first = registry.register({ requestId: "req-1", surface: "openai.chat", model: "m", stream: false });
    const second = registry.register({ requestId: "req-1", surface: "anthropic.messages", model: "m", stream: true });
    const other = registry.register({ requestId: "req-2", surface: "openai.chat", model: "m", stream: false });
    const anonymous = registry.register({ surface: "openai.chat", model: "m", stream: false });

    expect(registry.list({ requestId: "req-1" }).map((turn) => turn.turnId)).toEqual([first.turnId, second.turnId]);
    expect(registry.list({ requestId: "missing" })).toEqual([]);
    expect(registry.list()).toHaveLength(4);
    expect(registry.findByRequestId("req-1")).toMatchObject({
      turnId: first.turnId,
      requestId: "req-1",
      surface: "openai.chat",
      cancelledByOperator: false,
    });
    expect(registry.findByRequestId("missing")).toBeUndefined();

    expect(registry.cancelByRequestId("req-1")).toBe(2);
    expect(first.signal.aborted).toBe(true);
    expect(second.signal.aborted).toBe(true);
    expect(first.signal.reason).toMatchObject({ code: "request_cancelled" });
    expect(other.signal.aborted).toBe(false);
    expect(anonymous.signal.aborted).toBe(false);
    expect(registry.list({ requestId: "req-1" }).every((turn) => turn.cancelledByOperator)).toBe(true);
    expect(registry.wasCancelledByOperator(first.turnId)).toBe(true);
    expect(registry.cancelByRequestId("req-1")).toBe(2);
    expect(registry.cancelByRequestId("missing")).toBe(0);

    const snapshot = registry.list({ requestId: "req-1" })[0] as unknown as Record<string, unknown>;
    expect(snapshot).not.toHaveProperty("controller");
    expect(snapshot).not.toHaveProperty("signal");
    expect(registry.list({ requestId: "req-1" })[0]?.cancelledByOperator).toBe(true);
  });

  it("cancels all active turns and reports the matched count", () => {
    const registry = new TurnRegistry();
    const turns = [
      registry.register({ requestId: "a", surface: "openai.chat", model: "m", stream: false }),
      registry.register({ requestId: "b", surface: "openai.chat", model: "m", stream: true }),
      registry.register({ surface: "openai.chat", model: "m", stream: false }),
    ];

    expect(registry.cancelAll()).toBe(3);
    expect(turns.every((turn) => turn.signal.aborted)).toBe(true);
    expect(registry.list().every((turn) => turn.cancelledByOperator)).toBe(true);
    expect(registry.cancelAll()).toBe(3);
    expect(registry.size()).toBe(3);
    for (const turn of turns) registry.remove(turn.turnId);
    expect(registry.cancelAll()).toBe(0);
  });
});

describe("I-16 shared completion-event aggregator", () => {
  it("returns identical full objects from the helper and the pure event-list aggregator", () => {
    const events: CompletionEvent[] = [
      {
        kind: "start",
        sessionId: "ses_shared",
        messageId: "msg_shared",
        model: "opencode/seaglass-alpha-free",
        agent: "plan",
        variant: "high",
        reusedSession: true,
        reasoningEnabled: true,
        note: "shared note",
        fallbackFrom: PRIMARY,
        fallbackAttempts: 2,
      },
      { kind: "reasoning_delta", text: "think ", ordinal: 0 },
      { kind: "reasoning_end", text: "think ", ordinal: 0, messageId: "msg_shared" },
      { kind: "text_delta", text: "Hello", ordinal: 0 },
      { kind: "text_end", text: "Hello world", ordinal: 0, messageId: "msg_shared" },
      { kind: "tool_calls", calls: [{ id: "call_1", name: "lookup", arguments: "{}" }] },
      { kind: "native_tool", activity: { id: "tool_1", name: "bash", status: "called" } },
      {
        kind: "usage",
        usage: {
          inputTokens: 3,
          outputTokens: 4,
          reasoningTokens: 1,
          cacheReadTokens: 2,
          cacheWriteTokens: 1,
          totalTokens: 8,
        },
      },
      {
        kind: "end",
        finishReason: "stop",
        usage: {
          inputTokens: 3,
          outputTokens: 4,
          reasoningTokens: 1,
          cacheReadTokens: 2,
          cacheWriteTokens: 1,
          totalTokens: 8,
        },
        messageId: "msg_shared",
        rawFinish: "stop",
        cost: 0.125,
      },
    ];

    const helper = aggregate(request(), events);
    const pure = aggregateCompletionEvents(request(), events, "build");
    const reducer = createCompletionAggregator(request(), "build");
    for (const event of events) reducer.apply(event);

    expect(helper).toStrictEqual(pure);
    expect(reducer.result()).toStrictEqual(pure);
    expect(pure).toMatchObject({
      text: "Hello world",
      reasoning: "think ",
      finishReason: "stop",
      messageId: "msg_shared",
      cost: 0.125,
      fallbackFrom: PRIMARY,
      fallbackAttempts: 2,
      outputOrder: ["reasoning", "text"],
    });
  });

  it("matches the real collectCompletion result for the same streamed turn", async () => {
    const prompt = ({ sessionId }: PromptContext): OpencodeEvent[] => [
      eventFor(sessionId, "session.step.started", { assistantMessageID: "msg_real" }),
      eventFor(sessionId, "session.reasoning.delta", { assistantMessageID: "msg_real", ordinal: 0, delta: "plan " }),
      eventFor(sessionId, "session.text.delta", { assistantMessageID: "msg_real", ordinal: 0, delta: "Hel" }),
      eventFor(sessionId, "session.text.delta", { assistantMessageID: "msg_real", ordinal: 0, delta: "lo" }),
      eventFor(sessionId, "session.step.ended", {
        assistantMessageID: "msg_real",
        finish: "stop",
        tokens: { input: 9, output: 3, reasoning: 2, cache: { read: 1, write: 0 } },
        cost: 0.5,
      }),
      eventFor(sessionId, "session.execution.succeeded", { assistantMessageID: "msg_real" }),
    ];
    const streamed = harness({ prompt });
    const buffered = harness({ prompt });
    const input = request({ reasoning: { enabled: true, effort: "high" } });
    const events: CompletionEvent[] = [];
    for await (const event of runCompletion(input, streamed.deps)) events.push(event);
    const collected = await collectCompletion(input, buffered.deps);
    const helper = aggregate(input, events);

    expect(helper).toStrictEqual(collected);
    expect(aggregateCompletionEvents(input, events, "build")).toStrictEqual(collected);
  });
});
