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
import { collectCompletion, runCompletion, MAX_QUEUED_EVENTS, type CompletionDeps } from "../src/upstream/completion.js";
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
  options: {
    suppressReconnect?: boolean;
    /** Reconnect the global stream while the prompt POST is still in flight. */
    reconnectDuringPrompt?: boolean;
    /** Deliver the scripted frames this long after the prompt (default: now). */
    deliverAfterMs?: number;
  } = {},
): Harness {
  const config = testConfig({ modelCacheTtlMs: 60_000, ...configOverrides });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });

  const listeners = new Map<string, Set<EventListener>>();
  const reconnectListeners = new Set<() => void>();
  const interruptCalls: string[] = [];
  let callCount = 0;

  function fireReconnect(): void {
    // `suppressReconnect` reproduces the pre-fix orchestrator, which never
    // registered an `onReconnect` listener at all: the flag stays false.
    if (options.suppressReconnect === true) return;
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
      // The subscription opens before the prompt, so a reconnect here happens
      // while this turn has issued nothing and delivered no frame.
      if (options.reconnectDuringPrompt === true) fireReconnect();
      const deliver = (): void => {
        for (const event of script(sessionId, call)) emitTo(sessionId, event);
      };
      if (options.deliverAfterMs === undefined) queueMicrotask(deliver);
      else setTimeout(deliver, options.deliverAfterMs);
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
    fireReconnect,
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
  it("I-06 honours a configured short eventGraceMs instead of the default five seconds", async () => {
    const harnessed = harness(
      () => [
        event("session.step.started", { assistantMessageID: "msg_a1" }),
        event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" }),
      ],
      { eventGraceMs: 30, upstreamRequestTimeoutMs: 30_000, upstreamFirstTokenTimeoutMs: 30_000 },
    );
    const { events, done } = consume(harnessed);
    await waitFor(() => events.some((entry) => entry.kind === "text_delta"));
    const startedAt = Date.now();
    harnessed.fireReconnect();
    await done;
    const failure = events.at(-1);
    expect(failure?.kind).toBe("error");
    if (failure?.kind === "error") expect(failure.error.code).toBe("event_stream_lost");
    // One poll interval (1 s) may elapse before the paused queue observes the
    // gap, then the configured 30 ms grace expires; the default 5 s grace would
    // take at least six seconds.
    expect(Date.now() - startedAt).toBeLessThan(2_000);
  });

  it("I-06 honours a configured small queueMaxEvents budget", async () => {
    const harnessed = harness(
      () => [event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" })],
      { queueMaxEvents: 3, upstreamRequestTimeoutMs: 30_000, upstreamFirstTokenTimeoutMs: 30_000 },
    );
    const events: CompletionEvent[] = [];
    const iterator = runCompletion(request(), harnessed.deps);
    const first = await iterator.next();
    expect(first.done).toBe(false);
    if (first.done === true) throw new Error("expected start");
    events.push(first.value);
    const parked = iterator.next();
    for (let index = 0; index < 6; index += 1) {
      harnessed.emit(event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "x" }));
    }
    const next = await parked;
    let failure: CompletionEvent | undefined;
    if (next.done === false) {
      if (next.value.kind === "error") failure = next.value;
      else events.push(next.value);
    }
    if (failure === undefined) {
      for (let index = 0; index < 6; index += 1) {
        const step = await iterator.next();
        if (step.done) break;
        if (step.value.kind === "error") {
          failure = step.value;
          break;
        }
      }
    }
    expect(failure?.kind).toBe("error");
    if (failure?.kind === "error") {
      expect(failure.error.code).toBe("event_stream_lost");
      expect(failure.error.message).toContain("queue overflowed");
    }
    await iterator.return(undefined);
  });

  it("does not fail a healthy turn when the stream reconnects while the prompt is in flight", async () => {
    // `execute()` subscribes to `onReconnect` before it POSTs the prompt, so a
    // reconnect of the global `/api/event` stream used to arm `streamGap` even
    // though this turn had issued nothing and delivered no frame. The turn then
    // failed after the 5 s grace window with `503 event_stream_lost` and
    // interrupted a valid answer that only needed to outlive that window.
    const harnessed = harness(
      () => [
        event("session.text.started", { assistantMessageID: "msg_a1", ordinal: 0 }),
        event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "Hello world" }),
        event("session.step.ended", {
          assistantMessageID: "msg_a1",
          finish: "stop",
          tokens: { input: 3, output: 1, reasoning: 0, cache: { read: 0, write: 0 } },
        }),
        event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
      ],
      { upstreamRequestTimeoutMs: 20_000, upstreamFirstTokenTimeoutMs: 20_000 },
      // The reconnect fires inside `prompt()`, the terminal frame 6 s later: past
      // the 5 s grace window, inside the request budget.
      { reconnectDuringPrompt: true, deliverAfterMs: 6_000 },
    );

    const result = await collectCompletion(request(), harnessed.deps);

    expect(result.text).toBe("Hello world");
    expect(result.finishReason).toBe("stop");
    expect(harnessed.interruptCalls).toEqual([]);
  }, 20_000);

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

  it("fails the turn with event_stream_lost when the queued frame budget overflows", async () => {
    // The queue between the shared hub and one completion is bounded: a consumer
    // parked on a client that stopped reading must not let the hub grow the heap
    // at the upstream frame rate. Reaching the cap drops a frame, which is the
    // same kind of hole a reconnect leaves, so the turn fails loudly.
    const harnessed = harness(
      () => [event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" })],
      { upstreamRequestTimeoutMs: 30_000, upstreamFirstTokenTimeoutMs: 30_000 },
    );

    const received: CompletionEvent[] = [];
    const iterator = runCompletion(request(), harnessed.deps);
    const first = await iterator.next();
    expect(first.done).toBe(false);
    if (first.done === true) throw new Error("expected a start event");
    received.push(first.value);

    // Park the consumer on the 1 s wait, then push past the cap while it cannot
    // dequeue: the first `MAX_QUEUED_EVENTS` frames are queued, the next one is
    // rejected and flips the overflow flag.
    const parked = iterator.next();
    for (let index = 0; index <= MAX_QUEUED_EVENTS; index += 1) {
      harnessed.emit(event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "x" }));
    }

    const next = await parked;
    expect(next.done).toBe(false);
    if (next.done === true) throw new Error("expected an error event");
    received.push(next.value);

    const failure = received.at(-1);
    if (failure?.kind !== "error") throw new Error("expected an error event");
    expect(failure.error.code).toBe("event_stream_lost");
    expect(failure.error.status).toBe(503);
    expect(harnessed.interruptCalls).toEqual([SESSION_ID]);

    // The abort path must drop the sticky slot, exactly like a real gap.
    await iterator.return(undefined);
    expect(harnessed.sessions.list()).toHaveLength(0);
  });

  it("drains a burst below the queue cap in order without failing the turn", async () => {
    // The queue is drained with a read cursor instead of `shift()`, and the cap
    // must leave a legitimate burst untouched: a healthy turn queued behind one
    // slow frame still completes with every delta in order.
    const harnessed = harness(
      () => [event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" })],
      { upstreamRequestTimeoutMs: 30_000, upstreamFirstTokenTimeoutMs: 30_000 },
    );

    const iterator = runCompletion(request(), harnessed.deps);
    const first = await iterator.next();
    if (first.done === true) throw new Error("expected a start event");

    // Park the consumer on its 1 s wait, then queue a burst well below the cap
    // while it cannot dequeue. The parked wait itself consumes the scripted
    // frame, so the queue holds exactly `burst` frames when it resumes.
    const parked = iterator.next();
    const burst = MAX_QUEUED_EVENTS / 2;
    for (let index = 0; index < burst; index += 1) {
      harnessed.emit(event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "x" }));
    }
    const resumed = await parked;
    if (resumed.done === true) throw new Error("expected a queued event");
    expect(resumed.value.kind).toBe("text_delta");

    // Drain the queued burst; the first frame is the one the parked wait took.
    let drained = 1;
    let failure: CompletionEvent | undefined;
    while (drained < burst) {
      const step = await iterator.next();
      if (step.done === true) break;
      if (step.value.kind === "error") failure = step.value;
      if (step.value.kind === "text_delta") drained += 1;
    }
    expect(failure).toBeUndefined();
    expect(drained).toBe(burst);

    // Terminate the turn cleanly: a bounded queue must not fail a burst that
    // stayed under the cap, and the terminal event must still arrive. The
    // generator only removes its queue waiter once a `next()` call resolves, so
    // the terminal frame is emitted from a timer after the wait is registered.
    let terminal: CompletionEvent | undefined;
    while (terminal === undefined) {
      const pending = iterator.next();
      setTimeout(() => harnessed.emit(event("session.execution.succeeded", { assistantMessageID: "msg_a1" })), 20);
      const step = await pending;
      if (step.done === true) break;
      if (step.value.kind === "end" || step.value.kind === "error") terminal = step.value;
    }
    expect(terminal?.kind).toBe("end");
    await iterator.return(undefined);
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
