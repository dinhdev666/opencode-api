import { describe, expect, it } from "vitest";
import type { AppContext } from "../src/context.js";
import { createLogger } from "../src/logger.js";
import { createMetrics } from "../src/metrics/registry.js";
import { DrainController } from "../src/http/drain.js";
import { buildServer } from "../src/server.js";
import { UsageLedger } from "../src/usage/ledger.js";
import { collectCompletion, runCompletion, type CompletionDeps } from "../src/upstream/completion.js";
import type { EventHub, EventListener } from "../src/upstream/events.js";
import { ModelRegistry } from "../src/upstream/models.js";
import { SessionStore } from "../src/upstream/sessions.js";
import { TurnRegistry } from "../src/upstream/turns.js";
import type { OpencodeEvent } from "../src/types/opencode.js";
import { defaultModels, parseSseJson, testConfig } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/seaglass-alpha-free";
const payload = { model: MODEL, messages: [{ role: "user", content: "slow" }] };

function event(type: string, sessionId: string, data: Record<string, unknown> = {}): OpencodeEvent {
  return { id: `evt_${type}`, type, data: { sessionID: sessionId, ...data } };
}

function realContext() {
  const config = testConfig({ modelCacheTtlMs: 60_000 });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });
  const listeners = new Map<string, Set<EventListener>>();
  const interruptCalls: string[] = [];
  let sessionsCreated = 0;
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
    createSession: async () => ({ id: `ses_${++sessionsCreated}` }),
    prompt: async (sessionId: string) => {
      queueMicrotask(() => {
        for (const item of [
          event("session.step.started", sessionId, { assistantMessageID: `msg_${sessionId}` }),
          event("session.text.delta", sessionId, {
            assistantMessageID: `msg_${sessionId}`,
            ordinal: 0,
            delta: "partial",
          }),
        ]) {
          for (const listener of listeners.get(sessionId) ?? []) listener(item);
        }
      });
      return { id: "msg_user" };
    },
    interrupt: async (sessionId: string) => {
      interruptCalls.push(sessionId);
    },
    deleteSession: async () => undefined,
  };
  const models = new ModelRegistry(client as never, config, log);
  const sessions = new SessionStore(config, log, metrics);
  const turns = new TurnRegistry();
  const usage = new UsageLedger();
  const deps: CompletionDeps = { client: client as never, events, models, sessions, config, log, metrics, usage, turns };
  const ctx = {
    config,
    log,
    metrics,
    upstream: { status: () => ({ ready: true, source: "env", url: "http://127.0.0.1:1" }) },
    client,
    events,
    models,
    sessions,
    drain: new DrainController(),
    usage,
    turns,
    completion: { run: runCompletion, collect: collectCompletion },
  } as unknown as AppContext;
  return { ctx, turns, interruptCalls, deps };
}

async function waitFor<T>(probe: () => Promise<T | undefined>, timeoutMs = 2_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await probe();
    if (value !== undefined) return value;
    if (Date.now() >= deadline) throw new Error("timed out waiting for condition");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

describe("active-turn inventory and targeted cancellation (F-04)", () => {
  it("lists active turns, cancels only the targeted buffered turn, and cleans up", async () => {
    const { ctx, interruptCalls } = realContext();
    const app = await buildServer(ctx);
    try {
      const first = app.inject({ method: "POST", url: "/v1/chat/completions", headers: AUTH, payload });
      const second = app.inject({ method: "POST", url: "/v1/chat/completions", headers: AUTH, payload });
      const listed = await waitFor(async () => {
        const response = await app.inject({ method: "GET", url: "/admin/turns", headers: AUTH });
        const turns = (response.json() as { turns: Array<Record<string, unknown>> }).turns;
        return turns.length === 2 ? turns : undefined;
      });
      expect(listed[0]).toMatchObject({
        surface: "openai.chat",
        model: MODEL,
        stream: false,
        phase: "running",
        requestId: expect.any(String),
        sessionId: expect.stringMatching(/^ses_/),
        startedAt: expect.any(String),
      });
      expect((await app.inject({ method: "GET", url: "/admin/turns" })).statusCode).toBe(401);

      const firstId = listed[0]?.turnId as string;
      const secondId = listed[1]?.turnId as string;
      const cancelled = await app.inject({
        method: "DELETE",
        url: `/admin/turns/${firstId}`,
        headers: AUTH,
      });
      expect(cancelled.json()).toEqual({ turnId: firstId, cancelled: true });
      const firstResponse = await first;
      expect(firstResponse.statusCode).toBe(503);
      expect(firstResponse.json().error.code).toBe("request_cancelled");
      expect(interruptCalls).toEqual([listed[0]?.sessionId]);

      const remaining = await app.inject({ method: "GET", url: "/admin/turns", headers: AUTH });
      expect((remaining.json() as { turns: Array<{ turnId: string }> }).turns.map((turn) => turn.turnId)).toEqual([
        secondId,
      ]);

      const cancelSecond = await app.inject({
        method: "DELETE",
        url: `/admin/turns/${secondId}`,
        headers: AUTH,
      });
      expect(cancelSecond.json()).toEqual({ turnId: secondId, cancelled: true });
      expect((await second).statusCode).toBe(503);

      const unknown = await app.inject({
        method: "DELETE",
        url: "/admin/turns/turn_missing",
        headers: AUTH,
      });
      expect(unknown.json()).toEqual({ turnId: "turn_missing", cancelled: false });
      expect((await app.inject({ method: "GET", url: "/admin/turns", headers: AUTH })).json()).toEqual({ turns: [] });
    } finally {
      await app.close();
    }
  });

  it("reports operator cancellation as a terminal SSE error frame", async () => {
    const { ctx } = realContext();
    const app = await buildServer(ctx);
    try {
      const streaming = app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: { ...payload, stream: true },
      });
      const turn = await waitFor(async () => {
        const response = await app.inject({ method: "GET", url: "/admin/turns", headers: AUTH });
        return (response.json() as { turns: Array<{ turnId: string }> }).turns[0];
      });
      const cancel = await app.inject({
        method: "DELETE",
        url: `/admin/turns/${turn.turnId}`,
        headers: AUTH,
      });
      expect(cancel.json()).toEqual({ turnId: turn.turnId, cancelled: true });
      const response = await streaming;
      expect(response.statusCode).toBe(200);
      const frames = parseSseJson<{ error?: { code?: string } }>(response.body).map((frame) => frame.json);
      expect(frames.some((frame) => frame.error?.code === "request_cancelled")).toBe(true);
      expect(response.body).not.toContain("[DONE]");
    } finally {
      await app.close();
    }
  });
});
