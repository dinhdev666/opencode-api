/**
 * P1 regression: a mid-turn event-stream reconnect must fail the turn loudly
 * after a short grace window instead of silently truncating the answer.
 *
 * The fake hub below is reconnect-aware, unlike the one in
 * `test/completion.test.ts` (whose `onReconnect` is a no-op), so it can drive
 * `runCompletion` through a gap between two upstream connections. No network or
 * live OpenCode server is involved.
 */
import { describe, expect, it } from "vitest";
import { createLogger } from "../src/logger.js";
import { createMetrics, type Metrics } from "../src/metrics/registry.js";
import type { CompletionEvent, InternalRequest } from "../src/types/internal.js";
import type { OpencodeEvent } from "../src/types/opencode.js";
import type { OpencodeClient } from "../src/upstream/client.js";
import { collectCompletion, runCompletion, type CompletionDeps } from "../src/upstream/completion.js";
import type { EventHub, EventListener } from "../src/upstream/events.js";
import { ModelRegistry } from "../src/upstream/models.js";
import { SessionStore } from "../src/upstream/sessions.js";
import { defaultModels, testConfig } from "./helpers/context.js";

interface Harness {
  deps: CompletionDeps;
  sessions: SessionStore;
  /** Deliver an upstream event to the orchestrator as if it had been streamed. */
  emit: (event: OpencodeEvent) => void;
  /** Simulate the hub noticing that the upstream stream reconnected. */
  fireReconnect: () => void;
  interruptCalls: string[];
}

const SESSION_ID = "ses_test";

function harness(
  script: (sessionId: string, call: number) => OpencodeEvent[],
  configOverrides: Parameters<typeof testConfig>[0] = {},
  options: { suppressReconnect?: boolean } = {},
): Harness {
  const config = testConfig({ modelCacheTtlMs: 60_000, ...configOverrides });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });

  const listeners = new Map<string, Set<EventListener>>();
  const reconnectListeners = new Set<() => void>();
  const interruptCalls: string[] = [];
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
    async listModels() {
      return defaultModels();
    },
    async listProviders() {
      return [];
    },
    async listAgents() {
      return [{ id: "build", name: "Build", mode: "primary", hidden: false, request: {} }];
    },
    async createSession() {
      return { id: SESSION_ID };
    },
    async prompt(sessionId: string) {
      const call = callCount;
      callCount += 1;
      queueMicrotask(() => {
        for (const event of script(sessionId, call)) emitTo(sessionId, event);
      });
      return { id: "msg_user" };
    },
    async interrupt(sessionId: string) {
      interruptCalls.push(sessionId);
      return undefined;
    },
    async deleteSession() {
      return undefined;
    },
  } as unknown as OpencodeClient;

  function emitTo(sessionId: string, event: OpencodeEvent): void {
    for (const listener of listeners.get(sessionId) ?? []) listener(event);
  }

  const models = new ModelRegistry(client, config, log);
  const sessions = new SessionStore(config, log, metrics);
  const deps: CompletionDeps = { client, events, models, sessions, config, log, metrics };

  return {
    deps,
    sessions,
    interruptCalls,
    emit: (event: OpencodeEvent) => emitTo(SESSION_ID, event),
    fireReconnect: () => {
      // `suppressReconnect` reproduces the pre-fix orchestrator, which never
      // registered an `onReconnect` listener at all: the flag stays false.
      if (options.suppressReconnect === true) return;
      for (const listener of [...reconnectListeners]) listener();
    },
  };
}

/** Series of one counter out of `registry.getMetricsAsJSON()`. */
async function metricSeries(
  metrics: Metrics,
  name: string,
): Promise<Array<{ labels: Record<string, string>; value: number }>> {
  const json = (await metrics.registry.getMetricsAsJSON()) as unknown as Array<{
    name: string;
    values?: Array<{ labels?: Record<string, string>; value: number }>;
  }>;
  return (json.find((entry) => entry.name === name)?.values ?? []).map((value) => ({
    labels: value.labels ?? {},
    value: value.value,
  }));
}

function event(type: string, data: Record<string, unknown>): OpencodeEvent {
  return { id: `evt_${type}`, type, data: { sessionID: SESSION_ID, ...data } };
}

function request(): InternalRequest {
  return {
    surface: "openai.chat",
    model: "opencode/seaglass-alpha-free",
    messages: [{ role: "user", text: "Hello" }],
    stream: false,
    tools: [],
  };
}

/** Consume the generator into an array, exposed as a promise. */
function consume(harnessed: Harness): { events: CompletionEvent[]; done: Promise<void> } {
  const events: CompletionEvent[] = [];
  const done = (async () => {
    for await (const event of runCompletion(request(), harnessed.deps)) events.push(event);
  })();
  return { events, done };
}

describe("runCompletion after an event-stream reconnect", () => {
  it("fails the turn with event_stream_lost when no terminal event follows the gap", async () => {
    const harnessed = harness(
      () => [
        event("session.text.started", { assistantMessageID: "msg_a1", ordinal: 0 }),
        event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" }),
      ],
      // The gap grace window is capped by the request budget, so the failure is
      // reported as the specific gap error rather than a generic timeout.
      { upstreamRequestTimeoutMs: 300 },
    );

    const { events, done } = consume(harnessed);
    await waitFor(() => events.some((entry) => entry.kind === "text_delta"));
    harnessed.fireReconnect();
    await done;

    expect(events.map((entry) => entry.kind)).toEqual(["start", "text_delta", "error"]);
    const failure = events.at(-1);
    expect(failure?.kind).toBe("error");
    if (failure?.kind !== "error") throw new Error("expected an error event");
    expect(failure.error.code).toBe("event_stream_lost");
    expect(failure.error.status).toBe(503);
    expect(harnessed.interruptCalls).toEqual([SESSION_ID]);
  });

  it("reports the same gap as a generic timeout when the reconnect is not observed", async () => {
    // Pre-fix behaviour, pinned as a contrast: before `execute()` subscribed to
    // `onReconnect`, the gap was invisible, so the turn waited out the request
    // budget and ended as `timeout_error` after up to `upstreamRequestTimeoutMs`
    // (or truncated silently when a lost terminal event never arrived).
    const harnessed = harness(
      () => [
        event("session.text.started", { assistantMessageID: "msg_a1", ordinal: 0 }),
        event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" }),
      ],
      { upstreamRequestTimeoutMs: 300 },
      { suppressReconnect: true },
    );

    const { events, done } = consume(harnessed);
    await waitFor(() => events.some((entry) => entry.kind === "text_delta"));
    harnessed.fireReconnect();
    await done;

    expect(events.map((entry) => entry.kind)).toEqual(["start", "text_delta", "error"]);
    const failure = events.at(-1);
    if (failure?.kind !== "error") throw new Error("expected an error event");
    expect(failure.error.code).toBe("timeout_error");
    expect(harnessed.interruptCalls).toEqual([SESSION_ID]);
  });

  it("completes normally when the terminal event arrives inside the grace window", async () => {
    const harnessed = harness(
      () => [event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" })],
      { upstreamRequestTimeoutMs: 30_000 },
    );

    const { events, done } = consume(harnessed);
    await waitFor(() => events.some((entry) => entry.kind === "text_delta"));
    harnessed.fireReconnect();
    // Let the wait loop observe the gap and enter the grace window first.
    await delay(50);
    harnessed.emit(event("session.idle", { assistantMessageID: "msg_a1", outcome: "succeeded" }));
    await done;

    expect(events.some((entry) => entry.kind === "error")).toBe(false);
    const terminal = events.at(-1);
    expect(terminal?.kind).toBe("end");
    if (terminal?.kind !== "end") throw new Error("expected an end event");
    expect(terminal.finishReason).toBe("stop");
    expect(harnessed.interruptCalls).toEqual([]);
  });

  it("does not fail a turn that never sees a reconnect", async () => {
    const harnessed = harness(
      () => [
        event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" }),
        event("session.step.ended", {
          assistantMessageID: "msg_a1",
          finish: "stop",
          tokens: { input: 3, output: 1, reasoning: 0, cache: { read: 0, write: 0 } },
        }),
        event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
      ],
      { upstreamRequestTimeoutMs: 300 },
    );

    const { events, done } = consume(harnessed);
    await done;

    expect(events.some((entry) => entry.kind === "error")).toBe(false);
    const terminal = events.at(-1);
    expect(terminal?.kind).toBe("end");
  });

  it("releases the reserved session slot when the grace window expires", async () => {
    const harnessed = harness(
      (_sessionId, call) =>
        call === 0
          ? [
              event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "first" }),
              event("session.step.ended", {
                assistantMessageID: "msg_a1",
                finish: "stop",
                tokens: { input: 3, output: 1, reasoning: 0, cache: { read: 0, write: 0 } },
              }),
              event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
            ]
          : [event("session.text.delta", { assistantMessageID: "msg_a2", ordinal: 0, delta: "partial" })],
      { upstreamRequestTimeoutMs: 300 },
    );

    // Turn 1 completes and caches the sticky session.
    await collectCompletion(request(), harnessed.deps);
    expect(harnessed.sessions.list()).toHaveLength(1);

    // Turn 2 reuses that session (so its record is reserved `busy`) and then the
    // stream drops without a terminal event.
    const { events, done } = consume(harnessed);
    await waitFor(() => events.some((entry) => entry.kind === "text_delta"));
    harnessed.fireReconnect();
    await done;

    const failure = events.at(-1);
    if (failure?.kind !== "error") throw new Error("expected an error event");
    expect(failure.error.code).toBe("event_stream_lost");
    // The record must not survive the loss: the upstream session's state is
    // unknown after the gap, so the next turn starts a fresh one instead of
    // reusing a session that may already hold a different turn.
    expect(harnessed.sessions.list()).toHaveLength(0);
  });

  it("counts a lost event stream as an error with a bounded code", async () => {
    const harnessed = harness(
      () => [
        event("session.text.started", { assistantMessageID: "msg_a1", ordinal: 0 }),
        event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" }),
      ],
      { upstreamRequestTimeoutMs: 300 },
    );

    const { events, done } = consume(harnessed);
    await waitFor(() => events.some((entry) => entry.kind === "text_delta"));
    harnessed.fireReconnect();
    await done;

    const series = await metricSeries(harnessed.deps.metrics, "opencode_api_completions_total");
    const failure = series.find((entry) => entry.labels["finish_reason"] === "error");
    expect(failure?.value).toBe(1);
    // `event_stream_lost` is not a `FinishReason`; it belongs in the bounded
    // `error_code` dimension, where it used to be reported as a finish reason.
    expect(failure?.labels["error_code"]).toBe("event_stream_lost");
    expect(series.every((entry) => entry.labels["finish_reason"] !== "event_stream_lost")).toBe(true);
  });
});

async function waitFor(predicate: () => boolean, timeoutMs = 2_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await delay(5);
  }
  throw new Error("timed out waiting for condition");
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
