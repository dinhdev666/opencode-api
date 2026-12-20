import { describe, expect, it } from "vitest";
import { ApiError } from "../src/errors.js";
import { createLogger } from "../src/logger.js";
import { createMetrics } from "../src/metrics/registry.js";
import { collectCompletion, type CompletionDeps } from "../src/upstream/completion.js";
import type { EventHub, EventListener } from "../src/upstream/events.js";
import { ModelRegistry } from "../src/upstream/models.js";
import { SessionStore } from "../src/upstream/sessions.js";
import type { OpencodeEvent } from "../src/types/opencode.js";
import type { InternalRequest } from "../src/types/internal.js";
import { defaultModels, testConfig } from "./helpers/context.js";

const PRIMARY = "opencode/seaglass-alpha-free";
const FALLBACK = "opencode/big-pickle";

function event(type: string, data: Record<string, unknown> = {}): OpencodeEvent {
  return { id: `evt_${type}`, type, data: { sessionID: "ses_test", ...data } };
}

function successfulTurn(text: string, model: string): OpencodeEvent[] {
  return [
    event("session.step.started", { assistantMessageID: `msg_${model}`, model }),
    event("session.text.delta", { assistantMessageID: `msg_${model}`, ordinal: 0, delta: text }),
    event("session.step.ended", {
      assistantMessageID: `msg_${model}`,
      finish: "stop",
      tokens: { input: 1, output: 1, reasoning: 0, cache: { read: 0, write: 0 } },
    }),
    event("session.execution.succeeded", { assistantMessageID: `msg_${model}` }),
  ];
}

function request(overrides: Partial<InternalRequest> = {}): InternalRequest {
  return {
    surface: "openai.chat",
    model: PRIMARY,
    messages: [{ role: "user", text: "hello" }],
    stream: false,
    tools: [],
    ...overrides,
  };
}

interface HarnessOptions {
  createSession?: (modelId: string, call: number) => Promise<{ id: string }>;
  prompt?: (sessionId: string, call: number) => Promise<OpencodeEvent[]>;
}

function harness(options: HarnessOptions = {}) {
  const config = testConfig({
    modelCacheTtlMs: 60_000,
    modelFallbacks: { [PRIMARY]: [FALLBACK] },
  });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });
  const listeners = new Map<string, Set<EventListener>>();
  let sessionCall = 0;
  let promptCall = 0;
  const createdModels: string[] = [];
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
    createSession: async (payload: { model: { id: string } }) => {
      const call = sessionCall;
      sessionCall += 1;
      createdModels.push(payload.model.id);
      if (options.createSession !== undefined) return options.createSession(payload.model.id, call);
      return { id: `ses_${call}` };
    },
    prompt: async (sessionId: string) => {
      const call = promptCall;
      promptCall += 1;
      const scripted =
        options.prompt === undefined
          ? successfulTurn("fallback answer", FALLBACK)
          : await options.prompt(sessionId, call);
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
  };
  return { deps, createdModels };
}

describe("pre-output fallback model chains (F-06)", () => {
  it("falls back when session creation is transiently unavailable", async () => {
    const item = harness({
      createSession: async (modelId) => {
        if (modelId === "seaglass-alpha-free") {
          throw new ApiError(503, "overloaded_error", "busy", { code: "upstream_unavailable" });
        }
        return { id: "ses_fallback" };
      },
    });
    const result = await collectCompletion(request(), item.deps, {
      requestId: "req-fallback",
      keyFingerprint: "key:test",
    });
    expect(result.text).toBe("fallback answer");
    expect(result.model).toBe(FALLBACK);
    expect(result.fallbackFrom).toBe(PRIMARY);
    expect(result.fallbackAttempts).toBe(2);
    expect(item.createdModels).toEqual(["seaglass-alpha-free", "big-pickle"]);
  });

  it("falls back on a pre-output free-tier rate limit", async () => {
    const item = harness({
      prompt: async (_sessionId, call) => {
        if (call === 0) {
          throw new ApiError(429, "rate_limit_error", "Free usage limit reached.", {
            code: "provider.free-limit",
            retryAfterMs: 60_000,
          });
        }
        return successfulTurn("after retry", FALLBACK);
      },
    });
    const result = await collectCompletion(request(), item.deps);
    expect(result.text).toBe("after retry");
    expect(result.model).toBe(FALLBACK);
    expect(result.fallbackAttempts).toBe(2);
  });

  it("does not fall back after output has started", async () => {
    const item = harness({
      prompt: async () => [
        event("session.step.started", { assistantMessageID: "msg_primary" }),
        event("session.text.delta", { assistantMessageID: "msg_primary", ordinal: 0, delta: "partial" }),
        event("session.execution.failed", {
          error: { type: "provider.error", message: "boom", status: 500 },
        }),
      ],
    });
    await expect(collectCompletion(request(), item.deps)).rejects.toMatchObject({ status: 502 });
    expect(item.createdModels).toEqual(["seaglass-alpha-free"]);
  });

  it("does not fall back on a caller-fault client error", async () => {
    const item = harness({
      createSession: async () => {
        throw ApiError.badRequest("invalid prompt", { code: "invalid_request" });
      },
    });
    await expect(collectCompletion(request(), item.deps)).rejects.toMatchObject({ status: 400 });
    expect(item.createdModels).toEqual(["seaglass-alpha-free"]);
  });
});
