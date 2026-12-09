/**
 * Regression tests for accepted catalogue-audit findings U1-U4, C1 and C2.
 *
 * Every test drives the real modules through their documented seams only: a
 * loopback HTTP listener, `EventHubOptions.idleTimeoutMs`, the injectable
 * `UpstreamProcessOptions` (`spawn` / `probe` / `findBinary` / `discover`) and
 * the scripted completion harness copied from `test/completion.test.ts`. No live
 * OpenCode server and no network access is needed.
 *
 * Each `describe` is one finding id and pins the behaviour the fix introduced,
 * so reverting the fix makes the corresponding test fail.
 */
import { EventEmitter } from "node:events";
import fs from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { PassThrough } from "node:stream";
import { afterEach, describe, expect, it } from "vitest";
import { resolveVariant } from "../src/adapter/common/reasoning.js";
import { ApiError } from "../src/errors.js";
import { createLogger } from "../src/logger.js";
import { createMetrics, type Metrics } from "../src/metrics/registry.js";
import type { InternalRequest } from "../src/types/internal.js";
import type { OpencodeEvent } from "../src/types/opencode.js";
import { OpencodeClient } from "../src/upstream/client.js";
import { collectCompletion, type CompletionDeps } from "../src/upstream/completion.js";
import { EventHub, type EventListener } from "../src/upstream/events.js";
import { ModelRegistry } from "../src/upstream/models.js";
import {
  UpstreamProcess,
  type ProbeFn,
  type ProbeResult,
  type SpawnedChild,
} from "../src/upstream/process.js";
import { SessionStore } from "../src/upstream/sessions.js";
import { defaultModels, testConfig } from "./helpers/context.js";

// --------------------------------------------------------------- shared bits ---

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

const servers: Array<{ close: () => Promise<void> }> = [];

interface FakeUpstream {
  client: OpencodeClient;
  close: () => Promise<void>;
}

/**
 * A real HTTP listener that answers every request with one status and body.
 *
 * Mirrors `respondingUpstream()` from `test/client.test.ts`: the `fetch()`
 * classifier, the JSON parse and the metric labels all run for real.
 */
async function respondingUpstream(status: number, body: string): Promise<FakeUpstream> {
  const server = http.createServer((_request, response) => {
    response.writeHead(status, { "content-type": "application/json" });
    response.end(body);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;

  const close = async (): Promise<void> => {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  };
  servers.push({ close });

  const config = testConfig({ upstreamRequestTimeoutMs: 5_000 });
  const upstream = {
    resolve: async () => ({ url: `http://127.0.0.1:${port}`, password: undefined, source: "env" as const }),
    markStale: () => undefined,
    reprobe: () => undefined,
  } as unknown as UpstreamProcess;
  const client = new OpencodeClient(upstream, config, createLogger(config), createMetrics({ enabled: false }), {
    catalogueTimeoutMs: 5_000,
  });
  return { client, close };
}

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 10));

async function waitFor(predicate: () => boolean, timeoutMs = 5_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await tick();
  }
  throw new Error("timed out waiting for condition");
}

// ------------------------------------------------------------------------ U1 ---

/**
 * U1: the upstream error body carries its discriminator in `type` (the spelling
 * `docs/ARCHITECTURE.md` §2.5 documents), not only in `_tag`.
 *
 * Reading only `_tag` made a documented `{"type":"provider.free-limit", …}`
 * fall through to the `http_429` placeholder, so neither `retryAfterMs` nor the
 * provider code survived the HTTP path.
 */
describe("U1 upstream error bodies accept the documented type discriminator", () => {
  it("maps a 429 body that uses `type` to the provider code and retry hint", async () => {
    const upstream = await respondingUpstream(
      429,
      JSON.stringify({ type: "provider.free-limit", message: "free limit", retryAfterMs: 60_000 }),
    );

    await expect(upstream.client.prompt("ses_1", "hello")).rejects.toMatchObject({
      code: "provider.free-limit",
      status: 429,
      retryAfterMs: 60_000,
    });
  });

  it("still maps an error body that uses `_tag`", async () => {
    // Regression guard: the fix reads `type` *in addition to* `_tag`, so the
    // legacy spelling must keep producing the same classification.
    const upstream = await respondingUpstream(
      429,
      JSON.stringify({ _tag: "provider.free-limit", message: "free limit", retryAfterMs: 60_000 }),
    );

    await expect(upstream.client.prompt("ses_1", "hello")).rejects.toMatchObject({
      code: "provider.free-limit",
      status: 429,
      retryAfterMs: 60_000,
    });
  });
});

// ------------------------------------------------------------------------ U2 ---

/**
 * U2: the list accessors require an actual array and `getSession()` requires an
 * object.
 *
 * `response.data ?? []` returned a non-array payload typed as an array, so
 * `ModelRegistry` cached `{"data":{}}` as `agents` and `/admin/models/refresh`
 * escaped as a bare `TypeError` (HTTP 500) outside the `ApiError` taxonomy.
 */
describe("U2 catalogue accessors coerce a non-array data payload", () => {
  it("returns an empty array for every list accessor served `{\"data\":{}}`", async () => {
    const upstream = await respondingUpstream(200, '{"data":{}}');

    const agents = await upstream.client.listAgents();
    // `Array.isArray` first: a plain object typed as an array would pass a
    // `.toHaveLength(0)` check only by accident.
    expect(Array.isArray(agents)).toBe(true);
    expect(agents).toHaveLength(0);

    const providers = await upstream.client.listProviders();
    expect(Array.isArray(providers)).toBe(true);
    expect(providers).toHaveLength(0);

    const messages = await upstream.client.getMessages("x");
    expect(Array.isArray(messages)).toBe(true);
    expect(messages).toHaveLength(0);
  });

  it("rejects a session payload that is an array instead of an object", async () => {
    // An array passes `request()`'s JSON-object guard but is not a session, so
    // `getSession()` must fail as an upstream error rather than return it.
    const upstream = await respondingUpstream(200, '{"data":[]}');

    await expect(upstream.client.getSession("x")).rejects.toMatchObject({
      status: 503,
      code: "upstream_invalid_json",
    });
  });
});

// ------------------------------------------------------------------------ U3 ---

interface EventFixture {
  hub: EventHub;
  metrics: Metrics;
  connectionCount: () => number;
  close: () => Promise<void>;
}

const eventFixtures: EventFixture[] = [];

/**
 * Start a fake `/api/event` server that accepts the connection and never writes
 * the response head, and point an `EventHub` at it.
 *
 * Mirrors `eventFixture()` from `test/upstream-proposals.test.ts`.
 */
async function eventFixture(options: { idleTimeoutMs?: number } = {}): Promise<EventFixture> {
  let connections = 0;
  const server = http.createServer((request, response) => {
    if (!request.url?.startsWith("/api/event")) {
      response.writeHead(404);
      response.end();
      return;
    }
    connections += 1;
    // Deliberately never write the head: only the connect-phase watchdog can
    // settle this request, which is exactly the case under test.
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;

  const config = testConfig();
  const metrics = createMetrics({ enabled: false });
  const upstream = {
    resolve: async () => ({ url: `http://127.0.0.1:${port}`, password: undefined, source: "env" as const }),
  } as unknown as UpstreamProcess;
  const hub = new EventHub(upstream, config, createLogger(config), metrics, options);

  const fixture: EventFixture = {
    hub,
    metrics,
    connectionCount: () => connections,
    close: async () => {
      await hub.stop();
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
  eventFixtures.push(fixture);
  return fixture;
}

/**
 * U3: a connect-phase watchdog expiry is classified as `reason="idle"`.
 *
 * The connect timer *is* the idle watchdog (it bounds a server that accepts the
 * socket and never writes the head), so leaving `#dropReason` unset classified
 * it as `"ended"` and hid a hung upstream from an operator filtering the idle
 * series.
 */
describe("U3 a connect-phase watchdog expiry is an idle reconnect", () => {
  it("records reason=idle when the response head never arrives", async () => {
    const fixture = await eventFixture({ idleTimeoutMs: 100 });

    fixture.hub.start();
    // The backoff is 250 ms after the first idle attempt, so two connections
    // prove the hub reconnected and that the watchdog already fired once.
    await waitFor(() => fixture.connectionCount() >= 2);

    const series = await metricSeries(fixture.metrics, "opencode_api_event_stream_reconnects_total");
    const idle = series.find((entry) => matches(entry.labels, { reason: "idle" }));
    expect(idle?.value).toBeGreaterThanOrEqual(1);
  });
});

// ------------------------------------------------------------------------ U4 ---

/** Stand-in for a spawned `opencode serve` child. */
class FakeChild extends EventEmitter {
  readonly pid: number;
  readonly stdout = new PassThrough();
  readonly stderr = new PassThrough();
  readonly signals: NodeJS.Signals[] = [];
  exitCode: number | null = null;

  constructor(pid: number) {
    super();
    this.pid = pid;
  }

  kill(signal: NodeJS.Signals = "SIGTERM"): boolean {
    this.signals.push(signal);
    if (this.exitCode !== null) return false;
    this.exitCode = signal === "SIGTERM" ? 0 : null;
    // A real child reports its exit asynchronously.
    setImmediate(() => this.emit("exit", this.exitCode, signal));
    return true;
  }
}

interface ProcessHarness {
  process: UpstreamProcess;
  children: FakeChild[];
  metrics: Metrics;
  dataDir: string;
}

const processHarnesses: ProcessHarness[] = [];
const tempDirs: string[] = [];

/**
 * A `UpstreamProcess` over a scripted child and an injectable readiness probe.
 *
 * Mirrors the harness from `test/upstream-proposals.test.ts`; the probe is a
 * parameter because the re-probe outcome is what this finding is about.
 */
function processHarness(probe: ProbeFn): ProcessHarness {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-catalogue-"));
  tempDirs.push(dataDir);
  const children: FakeChild[] = [];
  const config = testConfig({
    dataDir,
    workdir: dataDir,
    upstreamAutostart: true,
    upstreamStartTimeoutMs: 2_000,
  });
  const metrics = createMetrics({ enabled: false });

  const process = new UpstreamProcess(config, createLogger(config), metrics, {
    findBinary: () => path.join(dataDir, "opencode"),
    discover: async () => undefined,
    probe,
    spawn: (_command, args) => {
      const child = new FakeChild(4_000 + children.length);
      children.push(child);
      const port = args[args.indexOf("--port") + 1] ?? "0";
      const url = `http://127.0.0.1:${port}`;
      setImmediate(() => {
        child.stdout.write(`server listening on ${url}\n`);
        child.stdout.write("server password fake-password\n");
      });
      return child as unknown as SpawnedChild;
    },
  });

  const harnessed: ProcessHarness = { process, children, metrics, dataDir };
  processHarnesses.push(harnessed);
  return harnessed;
}

/**
 * U4: a replacement spawned after a failed re-probe is counted as `stale`.
 *
 * The only caller of `reprobe()` is a timed-out request, so the replacement
 * exists because an endpoint was declared stale. Without the flag
 * `#nextStartReason()` counted it as `restart`, making a timeout-driven
 * replacement indistinguishable from an operator restart.
 */
describe("U4 a replacement after a failed re-probe is a stale restart", () => {
  it("counts reason=stale and never reason=restart", async () => {
    let probeResult: ProbeResult = "ok";
    const harnessed = processHarness(async () => probeResult);

    // Initial start: the first resolve spawns the child and records `initial`.
    await harnessed.process.resolve();
    expect(harnessed.children).toHaveLength(1);

    // A turn timed out, so the child's endpoint must be re-verified before any
    // replacement is spawned.
    harnessed.process.reprobe("Upstream request timed out");
    probeResult = "absent";
    await harnessed.process.resolve();
    expect(harnessed.children).toHaveLength(2);

    const series = await metricSeries(harnessed.metrics, "opencode_api_upstream_restarts_total");
    const stale = series.find((entry) => matches(entry.labels, { reason: "stale" }));
    expect(stale?.value).toBe(1);
    expect(series.some((entry) => matches(entry.labels, { reason: "restart" }))).toBe(false);
  });
});

// ------------------------------------------------------------------------ C1 ---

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

/**
 * Build completion dependencies whose upstream is a scripted event source.
 *
 * Copied verbatim from `test/completion.test.ts` on purpose (a `.test.ts` file
 * cannot be imported from): the script runs as soon as `prompt()` is called,
 * exactly like the real server.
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
      return {
        id: "ses_test",
        projectID: "p",
        cost: 0,
        tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
        time: { created: 0, updated: 0 },
        location: { directory: "/tmp" },
      };
    },
    async prompt(
      sessionId: string,
      text: string,
      files: unknown[] = [],
      requestOptions: { signal?: AbortSignal } = {},
    ) {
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
    event("session.step.started", {
      assistantMessageID: "msg_a1",
      agent: "build",
      model: { providerID: "opencode", id: "seaglass-alpha-free" },
      started: 0,
    }),
    event("session.text.started", { assistantMessageID: "msg_a1", ordinal: 0 }),
    ...text
      .split(" ")
      .map((word, index) =>
        event("session.text.delta", {
          assistantMessageID: "msg_a1",
          ordinal: 0,
          delta: index === 0 ? word : ` ${word}`,
        }),
      ),
    event("session.step.ended", {
      assistantMessageID: "msg_a1",
      finish,
      tokens: { input: 100, output: 5, reasoning: 0, cache: { read: 10, write: 0 } },
    }),
    event("session.execution.succeeded", { assistantMessageID: "msg_a1" }),
  ];
}

/**
 * C1: the tokens and cost of a completed step reach the metrics on failure
 * exits.
 *
 * `finalise()` was the only caller of `recordTokenUsage()`, so a step that
 * burned tokens and then failed (or hung until the request deadline) was still
 * billed by the provider but disappeared from `tokens_total` and `cost_total`.
 */
describe("C1 completed-step usage is recorded on failure exits", () => {
  /** A step that finished cleanly: 100 input / 5 output tokens and 0.25 cost. */
  const completedStep = (): OpencodeEvent[] => [
    event("session.step.started", {
      assistantMessageID: "msg_a1",
      agent: "build",
      model: { providerID: "opencode", id: "seaglass-alpha-free" },
      started: 0,
    }),
    event("session.step.ended", {
      assistantMessageID: "msg_a1",
      finish: "stop",
      cost: 0.25,
      tokens: { input: 100, output: 5, reasoning: 0, cache: { read: 0, write: 0 } },
    }),
  ];

  it("records the tokens and cost when the turn times out with no terminal event", async () => {
    const { deps, metrics } = harness(completedStep, {
      upstreamRequestTimeoutMs: 300,
      upstreamFirstTokenTimeoutMs: 60_000,
    });

    await expect(collectCompletion(request(), deps)).rejects.toMatchObject({ status: 504 });

    const tokens = await metricSeries(metrics, "opencode_api_tokens_total");
    expect(tokens.find((entry) => matches(entry.labels, { direction: "input" }))?.value).toBe(100);
    expect(tokens.find((entry) => matches(entry.labels, { direction: "output" }))?.value).toBe(5);

    const cost = await metricSeries(metrics, "opencode_api_cost_total");
    expect(cost.reduce((sum, entry) => sum + entry.value, 0)).toBeCloseTo(0.25, 6);
  });

  it("records the tokens when the turn fails after the step completed", async () => {
    const { deps, metrics } = harness(
      () => [
        ...completedStep(),
        event("session.execution.failed", {
          error: { type: "provider.error", message: "boom", status: 500 },
        }),
      ],
      { upstreamRequestTimeoutMs: 300, upstreamFirstTokenTimeoutMs: 60_000 },
    );

    await expect(collectCompletion(request(), deps)).rejects.toMatchObject({ status: 502 });

    const input = (await metricSeries(metrics, "opencode_api_tokens_total")).find((entry) =>
      matches(entry.labels, { direction: "input" }),
    );
    expect(input?.value).toBe(100);
  });

  it("records a successful turn exactly once", async () => {
    const { deps, metrics } = harness(() => simpleTurn("ok"));

    await collectCompletion(request(), deps);

    const input = (await metricSeries(metrics, "opencode_api_tokens_total")).find((entry) =>
      matches(entry.labels, { direction: "input" }),
    );
    // 200 would mean `finalise()` and the `finally` both published the usage.
    expect(input?.value).toBe(100);
  });
});

// ------------------------------------------------------------------------ C2 ---

/**
 * C2: an explicit `#none` variant reports `reasoningEnabled: false`.
 *
 * `reasoningVariants()` excludes `none` because a variant that disables thinking
 * must never be reported as surfacing it; the explicit-variant branch lacked the
 * same guard, so every surface published `x_opencode.reasoning.enabled: true`
 * while the model could not think and the Responses stream waited for a
 * reasoning item that never arrived.
 */
describe("C2 an explicit `#none` variant disables reasoning", () => {
  it("reports reasoning disabled for the explicit none variant", () => {
    const decision = resolveVariant({ available: ["none", "high"], explicitVariant: "none", mode: "always" });

    expect(decision).toMatchObject({ variant: "none", reasoningEnabled: false, effort: "none" });
  });

  it("stays disabled when the caller also requested reasoning", () => {
    const decision = resolveVariant({
      available: ["none", "high"],
      explicitVariant: "none",
      reasoning: { enabled: true, effort: "high" },
      mode: "on-request",
    });

    expect(decision.variant).toBe("none");
    expect(decision.reasoningEnabled).toBe(false);
  });

  it("still reports reasoning enabled for a real explicit variant", () => {
    // No over-correction: only the `none` effort is suppressed.
    const decision = resolveVariant({ available: ["none", "high"], explicitVariant: "high", mode: "always" });

    expect(decision).toMatchObject({ variant: "high", reasoningEnabled: true, effort: "high" });
  });
});

// ----------------------------------------------------------------- cleanup ---

afterEach(async () => {
  while (eventFixtures.length > 0) {
    const fixture = eventFixtures.pop();
    if (fixture) await fixture.close();
  }
  while (servers.length > 0) {
    const server = servers.pop();
    if (server) await server.close();
  }
  while (processHarnesses.length > 0) {
    const harnessed = processHarnesses.pop();
    if (harnessed) await harnessed.process.shutdown();
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
  }
});