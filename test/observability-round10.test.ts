import { describe, expect, it } from "vitest";
import pino from "pino";
import { buildServer } from "../src/server.js";
import { createLogger } from "../src/logger.js";
import { createMetrics, type Metrics } from "../src/metrics/registry.js";
import { TurnRegistry } from "../src/upstream/turns.js";
import { UsageLedger } from "../src/usage/ledger.js";
import { collectCompletion, runCompletion, type CompletionDeps } from "../src/upstream/completion.js";
import { ModelRegistry } from "../src/upstream/models.js";
import { SessionStore } from "../src/upstream/sessions.js";
import type { EventHub, EventListener } from "../src/upstream/events.js";
import type { OpencodeEvent } from "../src/types/opencode.js";
import type { InternalRequest } from "../src/types/internal.js";
import { createTestContext, defaultModels, testConfig } from "./helpers/context.js";

const MODEL = "opencode/seaglass-alpha-free";
const CANONICAL = `opencode/${MODEL.split("/")[1]}`;
const AUTH = { authorization: "Bearer test-key" };

function event(type: string, data: Record<string, unknown> = {}): OpencodeEvent {
  return { id: `evt_${type}`, type, data: { sessionID: "ses_test", ...data } };
}

function successEvents(
  text = "Hello",
  usage = { input: 10, output: 2, reasoning: 3, cache: { read: 5, write: 4 } },
  cost = 0.25,
): OpencodeEvent[] {
  return [
    event("session.step.started", { assistantMessageID: "msg_a1", agent: "build" }),
    event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: text }),
    event("session.step.ended", { assistantMessageID: "msg_a1", finish: "stop", tokens: usage, cost }),
    event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
  ];
}

function request(overrides: Partial<InternalRequest> = {}): InternalRequest {
  return {
    surface: "openai.chat",
    model: MODEL,
    messages: [{ role: "user", text: "prompt-secret-should-not-be-logged" }],
    stream: false,
    tools: [],
    ...overrides,
  };
}

interface Harness {
  deps: CompletionDeps;
  metrics: Metrics;
  usage: UsageLedger;
  turns: TurnRegistry;
  lines: string[];
}

function harness(
  script: (sessionId: string, call: number) => OpencodeEvent[],
  options: { gate?: Promise<void>; logLines?: boolean } = {},
): Harness {
  const config = testConfig({ modelCacheTtlMs: 60_000, logLevel: "info" });
  const lines: string[] = [];
  const log = options.logLines
    ? pino({ level: "info" }, { write(line: string) { lines.push(line); } } as never)
    : createLogger(testConfig({ modelCacheTtlMs: 60_000 }));
  const metrics = createMetrics({ enabled: false });
  const usage = new UsageLedger();
  const turns = new TurnRegistry();
  const listeners = new Map<string, Set<EventListener>>();
  let call = 0;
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
  const client = {
    listModels: async () => defaultModels(),
    listProviders: async () => [],
    listAgents: async () => [{ id: "build", name: "Build", mode: "primary", hidden: false, request: {} }],
    createSession: async () => ({ id: "ses_test" }),
    prompt: async (sessionId: string) => {
      if (options.gate !== undefined) await options.gate;
      const scripted = script(sessionId, call);
      call += 1;
      queueMicrotask(() => {
        for (const item of scripted) {
          for (const listener of listeners.get(sessionId) ?? []) listener(item);
        }
      });
      return { id: "msg_user" };
    },
    interrupt: async () => undefined,
    deleteSession: async () => undefined,
  };
  const deps: CompletionDeps = {
    client: client as never,
    events,
    models: new ModelRegistry(client as never, config, log),
    sessions: new SessionStore(config, log, metrics),
    config,
    log,
    metrics,
    usage,
    turns,
  };
  return { deps, metrics, usage, turns, lines };
}

async function metricValues(metrics: Metrics, name: string): Promise<Array<{ labels: Record<string, string>; value: number }>> {
  const json = (await metrics.registry.getMetricsAsJSON()) as unknown as Array<{
    name: string;
    values?: Array<{ labels?: Record<string, string>; value?: number }>;
  }>;
  return (json.find((entry) => entry.name === name)?.values ?? []).map((value) => ({
    labels: value.labels ?? {},
    value: value.value ?? 0,
  }));
}

describe("round 10 observability and ledger features", () => {
  it("F-02 records TTFT, active completions and cache-token directions", async () => {
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const item = harness(() => successEvents(), { gate });
    const running = collectCompletion(request(), item.deps);
    await new Promise((resolve) => setImmediate(resolve));

    const activeDuring = await metricValues(item.metrics, "opencode_api_active_completions");
    expect(activeDuring).toEqual([
      { labels: { surface: "openai.chat", stream: "false" }, value: 1 },
    ]);
    release?.();
    const result = await running;
    expect(result.text).toBe("Hello");

    const activeAfter = await metricValues(item.metrics, "opencode_api_active_completions");
    expect(activeAfter[0]?.value).toBe(0);
    const ttft = await metricValues(item.metrics, "opencode_api_time_to_first_token_seconds");
    expect(ttft.some((entry) => entry.labels["surface"] === "openai.chat" && entry.labels["model"] === CANONICAL && entry.labels["stream"] === "false")).toBe(true);

    const tokens = await metricValues(item.metrics, "opencode_api_tokens_total");
    const byDirection = Object.fromEntries(tokens.map((entry) => [entry.labels["direction"], entry.value]));
    expect(byDirection).toMatchObject({ input: 10, output: 2, reasoning: 3, cache_read: 5, cache_write: 4 });
  });

  it("F-03 and F-07 record ledger totals and exactly one safe audit line per turn", async () => {
    const item = harness(() => successEvents(), { logLines: true });
    const result = await collectCompletion(request(), item.deps, {
      requestId: "req-abc",
      keyFingerprint: "key:1234",
    });
    expect(result.text).toBe("Hello");

    const snapshot = item.usage.snapshot();
    expect(snapshot.totals).toMatchObject({
      turns: 1,
      succeeded: 1,
      failed: 0,
      cancelled: 0,
      inputTokens: 10,
      outputTokens: 2,
      reasoningTokens: 3,
      cacheReadTokens: 5,
      cacheWriteTokens: 4,
      cost: 0.25,
      costReportedTurns: 1,
    });
    expect(snapshot.byModel[CANONICAL]?.turns).toBe(1);
    expect(snapshot.bySurface["openai.chat"]?.turns).toBe(1);
    expect(snapshot.byKey["key:1234"]?.turns).toBe(1);
    expect(JSON.stringify(snapshot)).not.toContain("prompt-secret");

    const lines = item.lines.map((line) => JSON.parse(line) as Record<string, unknown>);
    const finished = lines.filter((line) => line["msg"] === "completion finished");
    expect(finished).toHaveLength(1);
    expect(finished[0]).toMatchObject({
      requestId: "req-abc",
      surface: "openai.chat",
      model: CANONICAL,
      stream: false,
      outcome: "success",
      finishReason: "stop",
      errorCode: "",
      sessionId: "ses_test",
      attempts: 1,
      inputTokens: 10,
      outputTokens: 2,
      reasoningTokens: 3,
      cacheReadTokens: 5,
      cacheWriteTokens: 4,
      cost: 0.25,
    });
    expect(typeof finished[0]?.["durationMs"]).toBe("number");
    expect(typeof finished[0]?.["firstTokenMs"]).toBe("number");
    const serialized = JSON.stringify(finished[0]);
    expect(serialized).not.toContain("prompt-secret");
    expect(serialized).not.toContain("Hello");
  });

  it("F-03 and F-07 classify failed and abandoned turns without double counting", async () => {
    const failed = harness(
      () => [
        event("session.step.started", { assistantMessageID: "msg_a1" }),
        event("session.step.ended", {
          assistantMessageID: "msg_a1",
          finish: "stop",
          tokens: { input: 10, output: 2, reasoning: 0, cache: { read: 5, write: 0 } },
          cost: 0.25,
        }),
        event("session.execution.failed", {
          error: { type: "provider.error", message: "boom", status: 500 },
        }),
      ],
      { logLines: true },
    );
    await expect(
      collectCompletion(request(), failed.deps, { requestId: "req-fail", keyFingerprint: "key:1234" }),
    ).rejects.toMatchObject({ status: 502 });
    expect(failed.usage.snapshot().totals).toMatchObject({
      turns: 1,
      failed: 1,
      succeeded: 0,
      inputTokens: 10,
      outputTokens: 2,
      cacheReadTokens: 5,
      cost: 0.25,
      costReportedTurns: 1,
    });
    const failLines = failed.lines.map((line) => JSON.parse(line) as Record<string, unknown>);
    expect(failLines.filter((line) => line["msg"] === "completion finished")).toHaveLength(1);
    expect(failLines.find((line) => line["msg"] === "completion finished")).toMatchObject({
      outcome: "failed",
      errorCode: "provider.error",
      inputTokens: 10,
      outputTokens: 2,
      cacheReadTokens: 5,
      cost: 0.25,
    });

    const abandoned = harness(() => successEvents("partial"), { logLines: true });
    const iterator = runCompletion(request(), abandoned.deps, { requestId: "req-abandon" });
    const first = await iterator.next();
    expect(first.done).toBe(false);
    const second = await iterator.next();
    expect(second.done).toBe(false);
    await iterator.return(undefined);
    expect(abandoned.usage.snapshot().totals).toMatchObject({ turns: 1, cancelled: 1 });
    const abandonLines = abandoned.lines.map((line) => JSON.parse(line) as Record<string, unknown>);
    const terminal = abandonLines.filter((line) => line["msg"] === "completion finished");
    expect(terminal).toHaveLength(1);
    expect(terminal[0]).toMatchObject({ requestId: "req-abandon", outcome: "cancelled" });
  });

  it("F-03 exposes the process ledger at GET /admin/usage behind admin auth", async () => {
    const ctx = createTestContext();
    ctx.usage.record({
      outcome: "success",
      keyFingerprint: "key:abcd",
      surface: "openai.chat",
      model: CANONICAL,
      usage: {
        inputTokens: 7,
        outputTokens: 3,
        reasoningTokens: 1,
        cacheReadTokens: 2,
        cacheWriteTokens: 0,
        totalTokens: 11,
      },
      cost: 0.5,
    });
    const app = await buildServer(ctx);
    try {
      expect((await app.inject({ method: "GET", url: "/admin/usage" })).statusCode).toBe(401);
      const response = await app.inject({ method: "GET", url: "/admin/usage", headers: AUTH });
      expect(response.statusCode).toBe(200);
      const body = response.json() as ReturnType<UsageLedger["snapshot"]>;
      expect(body.totals).toMatchObject({
        turns: 1,
        succeeded: 1,
        inputTokens: 7,
        outputTokens: 3,
        reasoningTokens: 1,
        cacheReadTokens: 2,
        cost: 0.5,
        costReportedTurns: 1,
      });
      expect(body.byKey["key:abcd"]?.turns).toBe(1);
      expect(JSON.stringify(body)).not.toContain("test-key");
    } finally {
      await app.close();
    }
  });
});
