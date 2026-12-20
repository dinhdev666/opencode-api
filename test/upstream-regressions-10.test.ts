import { EventEmitter } from "node:events";
import fs from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { PassThrough } from "node:stream";
import { describe, expect, it } from "vitest";
import { createLogger } from "../src/logger.js";
import { createMetrics } from "../src/metrics/registry.js";
import { loadConfig, resetConfigCache } from "../src/config.js";
import { buildServer } from "../src/server.js";
import { collectCompletion, type CompletionDeps } from "../src/upstream/completion.js";
import { ModelRegistry } from "../src/upstream/models.js";
import { UpstreamProcess, type SpawnedChild } from "../src/upstream/process.js";
import { SessionStore } from "../src/upstream/sessions.js";
import type { EventListener } from "../src/upstream/events.js";
import type { OpencodeEvent } from "../src/types/opencode.js";
import type { OpencodeModelInfo } from "../src/types/opencode.js";
import { createTestContext, defaultModels, testConfig } from "./helpers/context.js";
import { OpencodeClient } from "../src/upstream/client.js";

const MODEL = "opencode/seaglass-alpha-free";
const WEATHER = { name: "get_weather", description: "weather", parameters: { type: "object" } };

class FakeChild extends EventEmitter {
  readonly pid = 4_001;
  readonly stdout = new PassThrough();
  readonly stderr = new PassThrough();
  exitCode: number | null = null;

  kill(signal: NodeJS.Signals = "SIGTERM"): boolean {
    if (this.exitCode !== null) return false;
    this.exitCode = 0;
    setImmediate(() => this.emit("exit", 0, signal));
    return true;
  }
}

const delay = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

describe("round 10 upstream and persistence regressions", () => {
  it("B-03 never writes a credential value split across log chunks", async () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-log-redaction-"));
    const config = testConfig({
      dataDir,
      workdir: os.tmpdir(),
      upstreamAutostart: true,
      upstreamStartTimeoutMs: 2_000,
    });
    const log = createLogger(config);
    const metrics = createMetrics({ enabled: false });
    let child: FakeChild | undefined;
    const process = new UpstreamProcess(config, log, metrics, {
      findBinary: () => "/fake/opencode",
      discover: async () => undefined,
      spawn: () => {
        child = new FakeChild();
        setImmediate(() => {
          child?.stdout.write("server listening on http://127.0.0.1:20124\n");
          child?.stdout.write("server password fake-password\n");
        });
        return child as unknown as SpawnedChild;
      },
    });
    await process.resolve();
    await delay(20);
    const secret = "SECRETVALUE1234567890ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    // The line is deliberately longer than the old 64-character carry window and
    // the readiness line leaves a carry boundary inside this value.
    child?.stdout.write(`server password ${secret}garbage\n`);
    child?.stdout.write("server pass");
    child?.stdout.write(`word ${secret}\n`);
    // An oversized line is truncated, the rest of that line is dropped without
    // being retained, and the next complete line is still written.
    const oversized = "x".repeat(300_000);
    const continuation = "Y".repeat(500_000);
    child?.stdout.write(oversized);
    child?.stdout.write(continuation);
    child?.stdout.write("\nafter-truncation\n");
    await delay(50);
    await process.stop();
    await delay(150);
    const logPath = path.join(dataDir, "logs", "opencode-20124.log");
    const written = fs.existsSync(logPath) ? fs.readFileSync(logPath, "utf8") : "";
    expect(written).toContain("server password [redacted]");
    expect(written).not.toContain(secret);
    expect(written).not.toContain(secret.slice(5));

    expect(written).toContain("after-truncation");
    expect(written).toContain("truncated]");
    expect(written).not.toContain(continuation);
    fs.rmSync(dataDir, { recursive: true, force: true });
  });

  it("B-04 does not let a stale pre-turn delta disarm the terminal hold", async () => {
    const harness = completionHarness((_sessionId, call) =>
      call === 0
        ? simpleTurn("First", "msg_a1")
        : [
            stamped("session.text.delta", BEFORE_THIS_TURN, { assistantMessageID: "msg_old", delta: "old" }),
            event("session.execution.interrupted", { assistantMessageID: "msg_old" }),
            ...simpleTurn("Second", "msg_a2"),
          ],
    );
    const first = await collectCompletion(request(), harness.deps);
    expect(first.text).toBe("First");
    const second = await collectCompletion(
      request({
        messages: [
          { role: "user", text: "Hello" },
          { role: "assistant", text: "First" },
          { role: "user", text: "Again" },
        ],
      }),
      harness.deps,
    );
    expect(second.text).toBe("Second");
    expect(second.finishReason).toBe("stop");
  });

  it("B-04 guards a reused session whose previous turn ended before the upstream terminal", async () => {
    const envelope = '[[OPENCODE_TOOL_CALL]]{"name":"get_weather","arguments":{}}[[/OPENCODE_TOOL_CALL]]';
    const harness = completionHarness((_sessionId, call) =>
      call === 0
        ? [
            event("session.step.started", { assistantMessageID: "msg_a1" }),
            event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: envelope }),
            event("session.step.ended", {
              assistantMessageID: "msg_a1",
              finish: "stop",
              tokens: { input: 10, output: 2, reasoning: 0, cache: { read: 0, write: 0 } },
            }),
          ]
        : [
            // Even with a fresh timestamp, an old assistant id from the
            // early-finalised turn is rejected during the leftover guard.
            stamped("session.text.delta", Date.now() + 60_000, {
              assistantMessageID: "msg_a1",
              ordinal: 0,
              delta: "LEAK ",
            }),
            ...simpleTurn("Second", "msg_a2"),
          ],
    );
    const withTools = request({ tools: [WEATHER] });
    const first = await collectCompletion(withTools, harness.deps);
    expect(first.calls).toHaveLength(1);
    const second = await collectCompletion(
      request({
        tools: [WEATHER],
        messages: [
          { role: "user", text: "Hello" },
          { role: "assistant", text: "" },
          { role: "user", text: "Again" },
        ],
      }),
      harness.deps,
    );
    expect(second.text).toBe("Second");
    expect(second.finishReason).toBe("stop");
  });

  it("B-05 does not leak an unfinished tool envelope when the snapshot completes it", async () => {
    const envelope = '[[OPENCODE_TOOL_CALL]]{"name":"get_weather","arguments":{"city":"Hanoi"}}[[/OPENCODE_TOOL_CALL]]';
    const harness = completionHarness(() => [
      event("session.step.started", { assistantMessageID: "msg_a1" }),
      event("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: envelope.slice(0, -2) }),
      event("session.text.ended", { assistantMessageID: "msg_a1", ordinal: 0, text: envelope }),
      event("session.step.ended", {
        assistantMessageID: "msg_a1",
        finish: "stop",
        tokens: { input: 10, output: 2, reasoning: 0, cache: { read: 0, write: 0 } },
      }),
    ]);
    const result = await collectCompletion(request({ tools: [WEATHER] }), harness.deps);
    expect(result.calls).toHaveLength(1);
    expect(result.text).toBe("");
    expect(result.finishReason).toBe("tool_calls");
  });

  it("B-11 tolerates malformed optional catalogue fields instead of answering 500", async () => {
    const base = defaultModels()[0] as OpencodeModelInfo;
    const malformed = [
      {
        ...base,
        variants: [null],
        name: undefined,
        capabilities: { ...base.capabilities, input: ["text", 42], output: [null, "text"] },
      },
    ] as unknown as OpencodeModelInfo[];
    const ctx = createTestContext({ models: malformed });
    const app = await buildServer(ctx);
    try {
      const list = await app.inject({
        method: "GET",
        url: "/v1/models",
        headers: { authorization: "Bearer test-key" },
      });
      expect(list.statusCode).toBe(200);
      expect(JSON.parse(list.body).data[0].id).toBe(`${base.providerID}/${base.modelID}`);
      const unknown = await app.inject({
        method: "GET",
        url: "/v1/models/does-not-exist",
        headers: { authorization: "Bearer test-key" },
      });
      expect(unknown.statusCode).toBe(404);
      const completion = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { authorization: "Bearer test-key" },
        payload: {
          model: `${base.providerID}/${base.modelID}`,
          messages: [{ role: "user", content: "hi" }],
        },
      });
      expect(completion.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });

  it("B-12 deletes an expired persisted upstream session instead of dropping it silently", () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-sessions-"));
    const config = testConfig({
      dataDir,
      sessionPersist: true,
      instanceId: "pinned-instance",
      sessionTtlMs: 1_000,
      upstreamRequestTimeoutMs: 1_000,
    });
    const old = Date.now() - 10_000;
    fs.writeFileSync(
      path.join(dataDir, "sessions.json"),
      JSON.stringify({
        version: 1,
        fingerprint: "pinned-instance",
        records: {
          "k:ses_expired": {
            key: "k",
            sessionId: "ses_expired",
            model: "m",
            agent: "build",
            permissionProfile: "default",
            toolsHash: "none",
            deliveredCount: 1,
            prefixHash: "abc",
            createdAt: old - 1_000,
            lastUsedAt: old,
            busy: false,
            reusedCount: 0,
          },
        },
      }),
    );
    const log = createLogger(config);
    const metrics = createMetrics({ enabled: false });
    const sessions = new SessionStore(config, log, metrics);
    const evicted: string[] = [];
    sessions.onEvict((sessionId) => evicted.push(sessionId));
    expect(sessions.size()).toBe(0);
    expect(evicted).toEqual(["ses_expired"]);
    fs.rmSync(dataDir, { recursive: true, force: true });
  });

  it("B-23 rejects a malformed credential-bearing OPENCODE_SERVER_URL at startup", () => {
    const previous = process.env["OPENCODE_SERVER_URL"];
    try {
      process.env["OPENCODE_SERVER_URL"] = "http://user:topsecret@localhost:bad";
      resetConfigCache();
      let thrown: Error | undefined;
      try {
        loadConfig();
      } catch (error) {
        thrown = error as Error;
      }
      expect(thrown?.message).toMatch(/OPENCODE_SERVER_URL/);
      expect(thrown?.message).not.toContain("topsecret");
    } finally {
      if (previous === undefined) delete process.env["OPENCODE_SERVER_URL"];
      else process.env["OPENCODE_SERVER_URL"] = previous;
      resetConfigCache();
    }
  });

  it("I-02 bounds one upstream JSON response before buffering it", async () => {
    const server = http.createServer((_request, response) => {
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ data: "x".repeat(4_096) }));
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address() as AddressInfo;
    const config = testConfig({ maxUpstreamResponseBytes: 1_024, upstreamRequestTimeoutMs: 5_000 });
    const upstream = {
      resolve: async () => ({ url: `http://127.0.0.1:${address.port}`, source: "env" as const }),
      markStale: () => undefined,
      reprobe: () => undefined,
    };
    const client = new OpencodeClient(
      upstream as never,
      config,
      createLogger(config),
      createMetrics({ enabled: false }),
    );
    try {
      await expect(client.request("/api/model", { operation: "test" })).rejects.toMatchObject({
        status: 503,
        code: "upstream_invalid_json",
      });
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});

// ------------------------------------------------------------ completion harness ---

const BEFORE_THIS_TURN = 1_700_000_000_000;

interface CompletionHarness {
  deps: CompletionDeps;
}

function completionHarness(
  script: (sessionId: string, call: number) => OpencodeEvent[],
): CompletionHarness {
  const config = testConfig({ modelCacheTtlMs: 60_000 });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });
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
  } as never;
  const client = {
    listModels: async () => defaultModels(),
    listProviders: async () => [],
    listAgents: async () => [{ id: "build", name: "Build", mode: "primary", hidden: false, request: {} }],
    createSession: async () => ({ id: "ses_test" }),
    prompt: async (sessionId: string) => {
      const scripted = script(sessionId, call);
      call += 1;
      queueMicrotask(() => {
        for (const event of scripted) {
          for (const listener of listeners.get(sessionId) ?? []) listener(event);
        }
      });
      return { id: "msg_user" };
    },
    interrupt: async () => undefined,
    deleteSession: async () => undefined,
  } as never;
  const deps = {
    client,
    events,
    models: new ModelRegistry(client, config, log),
    sessions: new SessionStore(config, log, metrics),
    config,
    log,
    metrics,
  } as CompletionDeps;
  return { deps };
}

function event(type: string, data: Record<string, unknown> = {}): OpencodeEvent {
  return { id: `evt_${type}`, type, data: { sessionID: "ses_test", ...data } };
}

function stamped(type: string, created: number, data: Record<string, unknown> = {}): OpencodeEvent {
  return { id: `evt_${type}_${created}`, type, created, data: { sessionID: "ses_test", ...data } };
}

function simpleTurn(text: string, messageId: string): OpencodeEvent[] {
  return [
    event("session.step.started", { assistantMessageID: messageId, agent: "build" }),
    event("session.text.delta", { assistantMessageID: messageId, ordinal: 0, delta: text }),
    event("session.step.ended", {
      assistantMessageID: messageId,
      finish: "stop",
      tokens: { input: 10, output: 2, reasoning: 0, cache: { read: 0, write: 0 } },
    }),
    event("session.execution.succeeded", { assistantMessageID: messageId }),
  ];
}

function request(overrides: Record<string, unknown> = {}): Parameters<typeof collectCompletion>[0] {
  return {
    surface: "openai.chat",
    model: MODEL,
    messages: [{ role: "user", text: "Hello" }],
    stream: false,
    tools: [],
    ...overrides,
  } as Parameters<typeof collectCompletion>[0];
}
