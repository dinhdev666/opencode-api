/**
 * Upstream-layer regression tests for an audit pass (U-01 … U-07).
 *
 * Each block fails against the code before its fix. The completion block drives
 * the real `runCompletion` through a scripted event source, the process block
 * scripts the `opencode serve` child (nothing is spawned), and the client block
 * answers from a real HTTP listener.
 */
import { EventEmitter } from "node:events";
import fs from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { PassThrough } from "node:stream";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { Config } from "../src/config.js";
import { ApiError } from "../src/errors.js";
import { createLogger } from "../src/logger.js";
import { createMetrics } from "../src/metrics/registry.js";
import type { CompletionEvent, InternalRequest } from "../src/types/internal.js";
import type { OpencodeEvent, OpencodeSessionInfo } from "../src/types/opencode.js";
import { OpencodeClient } from "../src/upstream/client.js";
import { collectCompletion, runCompletion, type CompletionDeps } from "../src/upstream/completion.js";
import { EventHub, type EventListener } from "../src/upstream/events.js";
import { ModelRegistry } from "../src/upstream/models.js";
import { UpstreamProcess, type SpawnedChild } from "../src/upstream/process.js";
import { SessionStore } from "../src/upstream/sessions.js";
import { defaultModels, testConfig } from "./helpers/context.js";

const tempDirs: string[] = [];

function tempDir(prefix: string): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  vi.useRealTimers();
  for (const dir of tempDirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true });
});

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 10));

// ---------------------------------------------------------------- completion ---

const SESSION: OpencodeSessionInfo = {
  id: "ses_test",
  projectID: "project",
  cost: 0,
  tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
  time: { created: 0, updated: 0 },
  location: { directory: "/tmp" },
};

/** One scripted frame and the delay before the harness delivers it. */
interface ScriptStep {
  event: OpencodeEvent;
  delayMs?: number;
}

interface CompletionHarness {
  deps: CompletionDeps;
  sessions: SessionStore;
  /** Options passed to `createSession()`, in call order. */
  createSessionOptions: Array<{ signal?: AbortSignal }>;
  deletedSessions: string[];
  interruptCalls: string[];
}

/**
 * Completion dependencies over a scripted event source.
 *
 * Kept local to this file (rather than added to `test/helpers/context.ts`)
 * because it drives the real orchestrator, which the shared helper deliberately
 * replaces with a scripted runner.
 */
function completionHarness(
  script: (sessionId: string, call: number) => ScriptStep[],
  configOverrides: Parameters<typeof testConfig>[0] = {},
): CompletionHarness {
  const config = testConfig({ modelCacheTtlMs: 60_000, ...configOverrides });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });

  const listeners = new Map<string, Set<EventListener>>();
  const createSessionOptions: Array<{ signal?: AbortSignal }> = [];
  const deletedSessions: string[] = [];
  const interruptCalls: string[] = [];
  let callCount = 0;

  const deliver = (sessionId: string, step: ScriptStep): void => {
    for (const listener of listeners.get(sessionId) ?? []) listener(step.event);
  };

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

  const client = {
    async listModels() {
      return defaultModels();
    },
    async listProviders() {
      return [
        { id: "opencode", name: "OpenCode", activation: "enabled", package: "@opencode/ai/providers/openai-compatible" },
      ];
    },
    async listAgents() {
      return [{ id: "build", name: "Build", mode: "primary", hidden: false, request: {} }];
    },
    async createSession(_payload: Record<string, unknown>, options: { signal?: AbortSignal } = {}) {
      createSessionOptions.push(options);
      return SESSION;
    },
    async prompt(sessionId: string) {
      for (const step of script(sessionId, callCount++)) {
        if (step.delayMs === undefined) queueMicrotask(() => deliver(sessionId, step));
        else setTimeout(() => deliver(sessionId, step), step.delayMs);
      }
      return { id: "msg_user" };
    },
    async interrupt(sessionId: string) {
      interruptCalls.push(sessionId);
    },
    async deleteSession(sessionId: string) {
      deletedSessions.push(sessionId);
    },
  } as unknown as OpencodeClient;

  const models = new ModelRegistry(client, config, log);
  const sessions = new SessionStore(config, log, metrics);

  return {
    deps: { client, events, models, sessions, config, log, metrics },
    sessions,
    createSessionOptions,
    deletedSessions,
    interruptCalls,
  };
}

function frame(type: string, data: Record<string, unknown> = {}): OpencodeEvent {
  return { id: `evt_${type}`, type, data: { sessionID: "ses_test", ...data } };
}

function completionRequest(overrides: Partial<InternalRequest> = {}): InternalRequest {
  return {
    surface: "openai.chat",
    model: "opencode/seaglass-alpha-free",
    messages: [{ role: "user", text: "Hello" }],
    stream: false,
    tools: [],
    ...overrides,
  };
}

/** A canonical single-step turn that ends successfully. */
function textTurn(text: string): ScriptStep[] {
  return [
    { event: frame("session.step.started", { assistantMessageID: "msg_a1" }) },
    { event: frame("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: text }) },
    {
      event: frame("session.step.ended", {
        assistantMessageID: "msg_a1",
        finish: "stop",
        tokens: { input: 10, output: 2, reasoning: 0, cache: { read: 0, write: 0 } },
      }),
    },
    { event: frame("session.execution.succeeded", { assistantMessageID: "msg_a1" }) },
  ];
}

/** The `finish_reason` label of the single `completions_total` series. */
function lastEnd(events: CompletionEvent[]): Extract<CompletionEvent, { kind: "end" }> | undefined {
  for (let index = events.length - 1; index >= 0; index -= 1) {
    const event = events[index];
    if (event?.kind === "end") return event;
  }
  return undefined;
}

describe("U-01 interrupted turns are reported as cancelled", () => {
  it("maps session.execution.interrupted to finishReason cancelled", async () => {
    const harness = completionHarness(() => [
      { event: frame("session.step.started", { assistantMessageID: "msg_a1" }) },
      { event: frame("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" }) },
      { event: frame("session.execution.interrupted", { assistantMessageID: "msg_a1" }) },
    ]);

    const collected = await collectCompletion(completionRequest(), harness.deps);

    // The provider-side cancellation used to fall through to `finalise()` with
    // `"stop"`, so the caller saw a complete answer and the metric counted a
    // success; `"cancelled"` is what the Anthropic surface keys
    // `x_opencode.interrupted` on.
    expect(collected.finishReason).toBe("cancelled");
    expect(collected.text).toBe("partial");
  });

  it("maps session.idle with outcome interrupted to finishReason cancelled", async () => {
    const harness = completionHarness(() => [
      { event: frame("session.step.started", { assistantMessageID: "msg_a1" }) },
      { event: frame("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" }) },
      { event: frame("session.idle", { outcome: "interrupted" }) },
    ]);

    const seen: CompletionEvent[] = [];
    for await (const event of runCompletion(completionRequest(), harness.deps)) seen.push(event);

    expect(lastEnd(seen)?.finishReason).toBe("cancelled");
  });

  it("keeps a successful turn a normal stop", async () => {
    const harness = completionHarness(() => textTurn("done"));
    const collected = await collectCompletion(completionRequest(), harness.deps);
    expect(collected.finishReason).toBe("stop");
  });
});

describe("U-02 the caller's signal reaches the first createSession", () => {
  it("threads the caller signal into the first prepare()", async () => {
    const harness = completionHarness(() => textTurn("ok"));
    const controller = new AbortController();

    const iterator = runCompletion(completionRequest({ conversationKey: "signal-conv" }), harness.deps, {
      signal: controller.signal,
    });
    // `prepare()` runs before the generator's first yield, so `createSession()`
    // has already been called when the `start` event arrives.
    const first = await iterator.next();
    expect(first.done).toBe(false);

    // Only the replay path used to pass the signal, so a disconnect while
    // `POST /api/session` was in flight could not cancel it.
    expect(harness.createSessionOptions[0]?.signal).toBe(controller.signal);

    controller.abort();
    await iterator.return(undefined);
  });
});

describe("U-03 a cache-disabled turn stays stateless", () => {
  it("commits nothing, deletes the session it created and writes no state", async () => {
    vi.useFakeTimers();
    const dataDir = tempDir("opencode-cache-off-");
    const harness = completionHarness(() => textTurn("ok"), {
      sessionCacheEnabled: false,
      sessionPersist: true,
      dataDir,
    });

    const collected = await collectCompletion(completionRequest({ conversationKey: "stateless-conv" }), harness.deps);
    expect(collected.finishReason).toBe("stop");

    // `acquire()` refuses every candidate, but `finalise()` still committed the
    // session: the store, the gauge and `sessions.json` reported a cache that
    // `OPENCODE_SESSION_CACHE=false` documents as fully stateless.
    expect(harness.sessions.size()).toBe(0);
    expect(harness.deletedSessions).toEqual(["ses_test"]);

    // Past the debounce that a commit would have armed.
    vi.advanceTimersByTime(2_000);
    expect(fs.existsSync(path.join(dataDir, "sessions.json"))).toBe(false);
  });
});

describe("U-04 the first-token watchdog only bounds a silent upstream", () => {
  it("lets a turn that emits native tool activity outlive the text deadline", async () => {
    const harness = completionHarness(
      () => [
        { event: frame("session.step.started", { assistantMessageID: "msg_a1" }) },
        { event: frame("session.tool.input.started", { id: "tool_1", name: "bash" }), delayMs: 80 },
        { event: frame("session.tool.called", { id: "tool_1", input: { command: "ls" } }), delayMs: 160 },
        { event: frame("session.tool.success", { id: "tool_1", content: "file" }), delayMs: 240 },
        { event: frame("session.execution.succeeded", { assistantMessageID: "msg_a1" }), delayMs: 320 },
      ],
      { upstreamFirstTokenTimeoutMs: 150, upstreamRequestTimeoutMs: 5_000 },
    );

    const collected = await collectCompletion(completionRequest(), harness.deps);

    // Only text and reasoning refreshed the deadline, so a long native tool step
    // was killed after 150 ms with the factually wrong "produced no output".
    expect(collected.finishReason).toBe("stop");
    expect(collected.nativeTools.map((activity) => activity.status)).toEqual(["started", "called", "succeeded"]);
  });

  it("still fails a turn that goes quiet right after step.started", async () => {
    const harness = completionHarness(() => [{ event: frame("session.step.started", { assistantMessageID: "msg_a1" }) }], {
      upstreamFirstTokenTimeoutMs: 120,
      upstreamRequestTimeoutMs: 300,
    });

    await expect(collectCompletion(completionRequest(), harness.deps)).rejects.toMatchObject({ status: 504 });
    expect(harness.interruptCalls).toContain("ses_test");
  });

  it("still fails a turn that produces no frames at all", async () => {
    const harness = completionHarness(() => [], {
      upstreamFirstTokenTimeoutMs: 120,
      upstreamRequestTimeoutMs: 300,
    });

    await expect(collectCompletion(completionRequest(), harness.deps)).rejects.toMatchObject({ status: 504 });
  });
});

// -------------------------------------------------------------------- B-06 ---

describe("B-06 malformed event error payloads are validated", () => {
  it("keeps a non-string type, message and retryAfterMs out of the ApiError", async () => {
    const harness = completionHarness(() => [
      { event: frame("session.step.started", { assistantMessageID: "msg_a1" }) },
      {
        event: frame("session.execution.failed", {
          error: {
            type: { provider: "broken" },
            message: { nested: true },
            status: "502",
            retryAfterMs: "soon",
          },
        }),
      },
    ]);

    const error = (await collectCompletion(completionRequest(), harness.deps).catch(
      (reason: unknown) => reason,
    )) as ApiError;

    expect(error).toBeInstanceOf(ApiError);
    expect(error.status).toBe(502);
    expect(error.kind).toBe("upstream_error");
    expect(typeof error.code).toBe("string");
    expect(error.code).toBe("upstream_error");
    expect(typeof error.message).toBe("string");
    expect(error.retryAfterMs).toBeUndefined();
  });
});

// -------------------------------------------------------------------- B-07 ---

describe("B-07 snapshot-only output disarms the first-token watchdog", () => {
  it("keeps a turn whose text arrived only through session.text.ended alive", async () => {
    const harness = completionHarness(
      () => [
        { event: frame("session.step.started", { assistantMessageID: "msg_a1" }) },
        {
          event: frame("session.text.ended", { assistantMessageID: "msg_a1", ordinal: 0, text: "snapshot only" }),
          delayMs: 300,
        },
        // After the 1 s queue poll that would trip the unrefreshed 1100 ms
        // deadline, but before the refreshed deadline expires.
        { event: frame("session.execution.succeeded", { assistantMessageID: "msg_a1" }), delayMs: 1360 },
      ],
      { upstreamFirstTokenTimeoutMs: 1_100, upstreamRequestTimeoutMs: 5_000 },
    );

    const collected = await collectCompletion(completionRequest(), harness.deps);

    // The snapshot was emitted through the delta channel, but the watchdog was
    // not refreshed, so the turn was killed with "produced no output".
    expect(collected.finishReason).toBe("stop");
    expect(collected.text).toBe("snapshot only");
  });

  it("keeps a turn whose reasoning arrived only through session.reasoning.ended alive", async () => {
    const harness = completionHarness(
      () => [
        { event: frame("session.step.started", { assistantMessageID: "msg_a1" }) },
        {
          event: frame("session.reasoning.ended", { assistantMessageID: "msg_a1", ordinal: 0, text: "a thought" }),
          delayMs: 300,
        },
        { event: frame("session.execution.succeeded", { assistantMessageID: "msg_a1" }), delayMs: 1360 },
      ],
      { reasoningDefault: "always", upstreamFirstTokenTimeoutMs: 1_100, upstreamRequestTimeoutMs: 5_000 },
    );

    const collected = await collectCompletion(completionRequest(), harness.deps);

    expect(collected.finishReason).toBe("stop");
    expect(collected.reasoning).toBe("a thought");
  });
});

// -------------------------------------------------------------------- B-28 ---

describe("B-28 a reported zero cost survives the end event", () => {
  it("publishes cost: 0 when a step reported zero", async () => {
    const harness = completionHarness(() => [
      { event: frame("session.step.started", { assistantMessageID: "msg_a1" }) },
      { event: frame("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "free" }) },
      {
        event: frame("session.step.ended", {
          assistantMessageID: "msg_a1",
          finish: "stop",
          cost: 0,
          tokens: { input: 1, output: 1, reasoning: 0, cache: { read: 0, write: 0 } },
        }),
      },
      { event: frame("session.execution.succeeded", { assistantMessageID: "msg_a1" }) },
    ]);

    const collected = await collectCompletion(completionRequest(), harness.deps);

    // `cost: 0` was indistinguishable from "no step reported a cost", so a free
    // turn lost the provider fact the surfaces publish as `x_opencode.cost`.
    expect(collected.cost).toBe(0);
  });

  it("still omits cost when no step reported one", async () => {
    const harness = completionHarness(() => textTurn("done"));
    const collected = await collectCompletion(completionRequest(), harness.deps);
    expect(collected.cost).toBeUndefined();
  });

  it("publishes cost: 0 on the terminal error event", async () => {
    const harness = completionHarness(() => [
      { event: frame("session.step.started", { assistantMessageID: "msg_a1" }) },
      {
        event: frame("session.step.ended", {
          assistantMessageID: "msg_a1",
          finish: "stop",
          cost: 0,
          tokens: { input: 1, output: 1, reasoning: 0, cache: { read: 0, write: 0 } },
        }),
      },
      {
        event: frame("session.execution.failed", {
          error: { type: "provider.error", message: "boom", status: 502 },
        }),
      },
    ]);

    const events: CompletionEvent[] = [];
    for await (const event of runCompletion(completionRequest(), harness.deps)) {
      events.push(event);
      if (event.kind === "error") break;
    }
    const terminal = events.find((event) => event.kind === "error");
    expect(terminal).toBeDefined();
    if (terminal?.kind !== "error") throw new Error("expected a terminal error event");
    expect(terminal.cost).toBe(0);
  });
});

// -------------------------------------------------------------------- I-20 ---

describe("I-20 session.execution.stopped semantics", () => {
  it("keeps the current successful-stop mapping", async () => {
    // Unconfirmed upstream semantics: the installed OpenCode 2.5.1 binary has no
    // `session.execution.stopped` string at all, and its terminal execution
    // schema is started/succeeded/failed/interrupted. The frame is therefore
    // treated as a successful terminal until a supported CLI is observed
    // emitting it with cancellation semantics.
    const harness = completionHarness(() => [
      { event: frame("session.step.started", { assistantMessageID: "msg_a1" }) },
      { event: frame("session.text.delta", { assistantMessageID: "msg_a1", ordinal: 0, delta: "partial" }) },
      { event: frame("session.execution.stopped", { assistantMessageID: "msg_a1" }) },
    ]);

    const collected = await collectCompletion(completionRequest(), harness.deps);

    expect(collected.finishReason).toBe("stop");
    expect(collected.text).toBe("partial");
  });
});

// ------------------------------------------------------------------ process ---

/** Stand-in for a spawned `opencode serve` child. */
class ScriptedChild extends EventEmitter {
  readonly pid: number;
  readonly stdout = new PassThrough();
  readonly stderr = new PassThrough();
  exitCode: number | null = null;

  constructor(pid: number) {
    super();
    this.pid = pid;
  }

  kill(): boolean {
    if (this.exitCode !== null) return false;
    this.exitCode = 0;
    setImmediate(() => this.emit("exit", 0, "SIGTERM"));
    return true;
  }
}

interface ProcessHarness {
  upstream: UpstreamProcess;
  children: ScriptedChild[];
  config: Config;
}

function processHarness(
  options: { dataDir?: string; upstreamLogMaxBytes?: number; spawnError?: boolean } = {},
): ProcessHarness {
  const children: ScriptedChild[] = [];
  const config = testConfig({
    dataDir: options.dataDir ?? os.tmpdir(),
    workdir: os.tmpdir(),
    upstreamAutostart: true,
    upstreamStartTimeoutMs: 2_000,
    ...(options.upstreamLogMaxBytes === undefined ? {} : { upstreamLogMaxBytes: options.upstreamLogMaxBytes }),
  });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });

  const upstream = new UpstreamProcess(config, log, metrics, {
    findBinary: () => "/fake/opencode",
    discover: async () => undefined,
    probe: async () => "ok",
    spawn: (_command, args) => {
      const child = new ScriptedChild(6_000 + children.length);
      children.push(child);
      if (options.spawnError === true) {
        child.emit("error", new Error("spawn EACCES"));
        return child as unknown as SpawnedChild;
      }
      const port = args[args.indexOf("--port") + 1] ?? "0";
      setImmediate(() => {
        child.stdout.write(`server listening on http://127.0.0.1:${port}\n`);
        child.stdout.write("server password fake-password\n");
      });
      return child as unknown as SpawnedChild;
    },
  });

  return { upstream, children, config };
}

/** Read the log file once it contains `marker`. */
async function readFileUntil(file: string, marker: string): Promise<string> {
  for (let attempt = 0; attempt < 200; attempt += 1) {
    if (fs.existsSync(file)) {
      const text = fs.readFileSync(file, "utf8");
      if (text.includes(marker)) return text;
    }
    await tick();
  }
  return fs.existsSync(file) ? fs.readFileSync(file, "utf8") : "";
}

/**
 * Read the log file once its length has stopped changing.
 *
 * A rotation rewrites the file, so the exact content depends on where the
 * redaction carry happened to cut; only the bound is asserted.
 */
async function readStableFile(file: string): Promise<string> {
  let previous = "";
  let stableFor = 0;
  for (let attempt = 0; attempt < 200; attempt += 1) {
    const text = fs.existsSync(file) ? fs.readFileSync(file, "utf8") : "";
    stableFor = text.length > 0 && text.length === previous.length ? stableFor + 1 : 0;
    if (stableFor >= 3) return text;
    previous = text;
    await tick();
  }
  return previous;
}

/** Write `count` distinguishable chunks to the child's stdout. */
function writeChunks(child: ScriptedChild, count: number): void {
  for (let index = 0; index < count; index += 1) {
    child.stdout.write(`${String(index).padStart(4, "0")}-${"x".repeat(60)}\n`);
  }
}

describe("U-05 a failed spawn releases the exit registry", () => {
  it("drops the instance after the spawn error settles", async () => {
    const before = UpstreamProcess.liveInstanceCount;
    const harness = processHarness({ spawnError: true });

    await expect(harness.upstream.resolve()).rejects.toMatchObject({ code: "upstream_unavailable" });
    // `#starting` is cleared by the `.finally()`; the release attempt inside the
    // `error` handler is refused because that promise was still in flight, so
    // the instance used to stay in the static set for the process lifetime.
    await tick();
    expect(UpstreamProcess.liveInstanceCount).toBe(before);
  });
});

describe("U-07 the child log file is bounded", () => {
  it("truncates the log once it outgrows the configured cap", async () => {
    const dataDir = tempDir("opencode-logcap-");
    const harness = processHarness({ dataDir, upstreamLogMaxBytes: 256 });
    await harness.upstream.resolve();

    const child = harness.children[0];
    if (!child) throw new Error("expected a spawned child");
    writeChunks(child, 40);

    const logFile = path.join(dataDir, "logs", `opencode-${harness.config.upstreamPort}.log`);
    const written = await readStableFile(logFile);

    // 40 × 65 bytes of chunks alone are ~2.6 kB; the cap must keep the file
    // near one chunk over the cap instead of growing for the child's lifetime.
    expect(written.length).toBeGreaterThan(0);
    expect(written.length).toBeLessThan(1_000);
    await harness.upstream.stop();
  });

  it("keeps appending when the cap is disabled", async () => {
    const dataDir = tempDir("opencode-logno-");
    const harness = processHarness({ dataDir, upstreamLogMaxBytes: 0 });
    await harness.upstream.resolve();

    const child = harness.children[0];
    if (!child) throw new Error("expected a spawned child");
    writeChunks(child, 40);

    const logFile = path.join(dataDir, "logs", `opencode-${harness.config.upstreamPort}.log`);
    const written = await readFileUntil(logFile, "0039-");

    expect(written).toContain("0000-");
    expect(written.length).toBeGreaterThan(2_000);
    await harness.upstream.stop();
  });
});

// ------------------------------------------------------------------- client ---

interface MalformedUpstream {
  client: OpencodeClient;
  close: () => Promise<void>;
}

/** A real HTTP listener that answers every request with `body` and HTTP 200. */
async function malformedUpstream(body: string): Promise<MalformedUpstream> {
  const server = http.createServer((_request, response) => {
    response.writeHead(200, { "content-type": "application/json" });
    response.end(body);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;

  const config = testConfig({ upstreamRequestTimeoutMs: 2_000 });
  const upstream = {
    resolve: async () => ({ url: `http://127.0.0.1:${port}`, password: undefined, source: "env" as const }),
    markStale: () => undefined,
    reprobe: () => undefined,
  } as unknown as UpstreamProcess;

  return {
    client: new OpencodeClient(upstream, config, createLogger(config), createMetrics({ enabled: false })),
    close: async () => {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

describe("U-06 a 2xx body without a usable data field is an ApiError", () => {
  it("rejects an empty envelope from createSession with upstream_invalid_json", async () => {
    for (const body of ["{}", '{"data":null}']) {
      const fixture = await malformedUpstream(body);
      try {
        await expect(fixture.client.createSession({})).rejects.toMatchObject({
          status: 503,
          code: "upstream_invalid_json",
        });
      } finally {
        await fixture.close();
      }
    }
  });

  it("rejects prompt the same way instead of a bare TypeError", async () => {
    const fixture = await malformedUpstream('{"data":null}');
    try {
      await expect(fixture.client.prompt("ses_1", "hi")).rejects.toMatchObject({
        status: 503,
        code: "upstream_invalid_json",
      });
    } finally {
      await fixture.close();
    }
  });

  it("keeps deleteSession best-effort, because it never dereferences the payload", async () => {
    // The documented contract of a delete is only that the upstream accepted the
    // DELETE; its success body is not part of the verified protocol, so a 2xx
    // JSON object without a `data` field must not turn a successful cleanup into
    // a rejection.
    for (const body of ["{}", '{"data":null}', '{"data":true}']) {
      const fixture = await malformedUpstream(body);
      try {
        await expect(fixture.client.deleteSession("ses_1")).resolves.toBeUndefined();
      } finally {
        await fixture.close();
      }
    }
  });
});
