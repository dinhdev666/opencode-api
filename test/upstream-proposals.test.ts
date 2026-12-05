/**
 * Regression tests for the accepted upstream findings U1-U5 and U8-U10.
 *
 * Every test drives the real modules through the documented seams only:
 * `UpstreamProcessOptions` (`spawn` / `probe` / `findBinary` / `discover`),
 * `EventHubOptions.idleTimeoutMs`, `OpencodeClientOptions.catalogueTimeoutMs`
 * and `createTestContext` from `test/helpers/context.ts`. No live OpenCode
 * server and no network access is needed.
 */
import { createHash } from "node:crypto";
import { EventEmitter } from "node:events";
import fs from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { PassThrough } from "node:stream";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { Config } from "../src/config.js";
import type { InternalMessage } from "../src/types/internal.js";
import { createLogger } from "../src/logger.js";
import { createMetrics, type Metrics } from "../src/metrics/registry.js";
import { OpencodeClient } from "../src/upstream/client.js";
import { EventHub } from "../src/upstream/events.js";
import { UpstreamProcess, type SpawnedChild } from "../src/upstream/process.js";
import { SessionStore, deriveKey } from "../src/upstream/sessions.js";
import { createTestContext, testConfig } from "./helpers/context.js";

/** Stand-in for a spawned `opencode serve` child. */
class FakeChild extends EventEmitter {
  readonly pid: number;
  readonly stdout = new PassThrough();
  readonly stderr = new PassThrough();
  readonly signals: NodeJS.Signals[] = [];
  exitCode: number | null = null;

  constructor(
    pid: number,
    /** A child that survives every signal, so only the exit path reaps it. */
    private readonly stubborn = false,
  ) {
    super();
    this.pid = pid;
  }

  kill(signal: NodeJS.Signals = "SIGTERM"): boolean {
    this.signals.push(signal);
    if (this.exitCode !== null) return false;
    if (this.stubborn) return true;
    this.exitCode = signal === "SIGTERM" ? 0 : null;
    // A real child reports its exit asynchronously.
    setImmediate(() => this.emit("exit", this.exitCode, signal));
    return true;
  }

  /** Simulate an unexpected death (no signal from the gateway). */
  crash(): void {
    if (this.exitCode !== null) return;
    this.exitCode = 1;
    this.emit("exit", 1, null);
  }
}

interface HarnessOptions {
  /** Write the readiness lines at all (false simulates a failed start). */
  ready?: boolean;
  /** How long the scripted child waits before reporting readiness. */
  readyMs?: number;
  /**
   * Write this text to stderr in these pieces, as separate chunks.
   *
   * The pieces are written on separate turns of the event loop: a stream with
   * no reader coalesces two synchronous writes into one chunk, which would hide
   * a marker split across a chunk boundary.
   */
  stderrChunks?: string[];
  upstreamStartTimeoutMs?: number;
  /** Explicit upstream server; bypasses the spawn path. */
  upstreamUrl?: string;
  /** Fail the spawn with this error instead of reporting readiness. */
  spawnError?: string;
  /** Keep the child alive through every signal. */
  stubborn?: boolean;
}

interface Harness {
  process: UpstreamProcess;
  children: FakeChild[];
  config: Config;
  metrics: Metrics;
  dataDir: string;
}

const tempDirs: string[] = [];

function harness(options: HarnessOptions = {}): Harness {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-proposals-"));
  tempDirs.push(dataDir);
  const children: FakeChild[] = [];
  const config = testConfig({
    dataDir,
    workdir: dataDir,
    upstreamAutostart: true,
    upstreamStartTimeoutMs: options.upstreamStartTimeoutMs ?? 2_000,
    ...(options.upstreamUrl === undefined ? {} : { upstreamUrl: options.upstreamUrl }),
  });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });
  const spawnError = options.spawnError;

  const process = new UpstreamProcess(config, log, metrics, {
    findBinary: () => path.join(dataDir, "opencode"),
    discover: async () => undefined,
    spawn: (_command, args) => {
      const child = new FakeChild(4_000 + children.length, options.stubborn === true);
      children.push(child);
      const port = args[args.indexOf("--port") + 1] ?? "0";
      const url = `http://127.0.0.1:${port}`;
      const pieces = options.stderrChunks ?? [];
      for (const [index, piece] of pieces.entries()) {
        if (piece.length === 0) continue;
        if (index === 0) child.stderr.write(piece);
        else setTimeout(() => child.stderr.write(piece), index * 10);
      }
      if (spawnError !== undefined) {
        setImmediate(() => child.emit("error", new Error(spawnError)));
      } else if (options.ready !== false) {
        const announce = (): void => {
          child.stdout.write(`server listening on ${url}\n`);
          child.stdout.write("server password fake-password\n");
        };
        const readyMs = options.readyMs ?? 0;
        if (readyMs === 0) setImmediate(announce);
        else setTimeout(announce, readyMs);
      } else {
        // Fail the start: the child exits before reporting readiness.
        setImmediate(() => child.crash());
      }
      return child as unknown as SpawnedChild;
    },
  });

  return { process, children, config, metrics, dataDir };
}

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 10));

/** Read a file once the async write stream behind it has flushed. */
async function readFileEventually(file: string): Promise<string> {
  for (let attempt = 0; attempt < 100; attempt += 1) {
    if (fs.existsSync(file)) {
      const text = fs.readFileSync(file, "utf8");
      if (text.length > 0) return text;
    }
    await tick();
  }
  return "";
}

async function waitFor(predicate: () => boolean, timeoutMs = 3_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await tick();
  }
  throw new Error("timed out waiting for condition");
}

/** Resolve and return the rejection reason. */
async function resolveFailure(target: UpstreamProcess): Promise<Error> {
  return (await target.resolve().catch((reason: unknown) => reason)) as Error;
}

/** A client over a scripted `UpstreamProcess` that records lifecycle calls. */
function clientOver(url: string, catalogueTimeoutMs = 5_000): OpencodeClient {
  const ctx = createTestContext({ config: { upstreamRequestTimeoutMs: 5_000 } });
  const upstream = {
    resolve: async () => ({ url, password: undefined, source: "env" as const }),
    markStale: () => undefined,
    reprobe: () => undefined,
  } as unknown as UpstreamProcess;
  return new OpencodeClient(upstream, ctx.config, ctx.log, ctx.metrics, { catalogueTimeoutMs });
}

/**
 * A server that answers with `status` and a body it never finishes.
 *
 * The body stays unread unless the client consumes or cancels it, which is what
 * makes an uncancelled early return observable as a connection that never
 * closes.
 */
async function stallingServer(
  status: number,
  body: string,
): Promise<{ url: string; closedCount: () => number; close: () => Promise<void> }> {
  let closed = 0;
  const server = http.createServer((_request, response) => {
    response.on("close", () => {
      closed += 1;
    });
    response.writeHead(status, { "content-type": "application/json" });
    response.write(body);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${address.port}`,
    closedCount: () => closed,
    close: async () => {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

interface EventFixture {
  hub: EventHub;
  connectionCount: () => number;
  closedCount: () => number;
  close: () => Promise<void>;
}

const eventFixtures: EventFixture[] = [];
const servers: Array<{ close: () => Promise<void> }> = [];

/** Start a fake `/api/event` server and point an EventHub at it. */
async function eventFixture(
  handle: (response: http.ServerResponse, connection: number) => void,
  options: { idleTimeoutMs?: number } = {},
): Promise<EventFixture> {
  let connections = 0;
  let closed = 0;
  const server = http.createServer((request, response) => {
    if (!request.url?.startsWith("/api/event")) {
      response.writeHead(404);
      response.end();
      return;
    }
    connections += 1;
    const connection = connections;
    response.on("close", () => {
      closed += 1;
    });
    handle(response, connection);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address() as AddressInfo;

  const config = testConfig();
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });
  const upstream = {
    resolve: async () => ({ url: `http://127.0.0.1:${address.port}`, password: undefined, source: "env" as const }),
  } as unknown as UpstreamProcess;
  const hub = new EventHub(upstream, config, log, metrics, {
    ...(options.idleTimeoutMs === undefined ? {} : { idleTimeoutMs: options.idleTimeoutMs }),
  });

  const fixture: EventFixture = {
    hub,
    connectionCount: () => connections,
    closedCount: () => closed,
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
 * The `process` `exit` hook the first spawn of this file installs.
 *
 * `UpstreamProcess` registers it with `process.once("exit", …)` exactly once per
 * process, so the listener is recorded as it is registered instead of being
 * picked out of `process.listeners("exit")` (which also holds unrelated
 * listeners).
 */
const exitHooks: Array<() => void> = [];
const originalProcessOnce = process.once;
process.once = function (event: string | symbol, listener: (...args: unknown[]) => void) {
  if (event === "exit") exitHooks.push(listener as () => void);
  return originalProcessOnce.call(process, event, listener);
} as unknown as typeof process.once;

function exitHook(): (() => void) | undefined {
  return exitHooks[exitHooks.length - 1];
}

afterEach(async () => {
  while (eventFixtures.length > 0) {
    const fixture = eventFixtures.pop();
    if (fixture) await fixture.close();
  }
  while (servers.length > 0) {
    const server = servers.pop();
    if (server) await server.close();
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
  }
  vi.restoreAllMocks();
});

// ------------------------------------------------------------------------ U1 ---

describe("U1 log-file redaction across a chunk boundary", () => {
  it("masks a password marker the child's pipe split across two chunks", async () => {
    const { process, config, dataDir } = harness({
      readyMs: 100,
      stderrChunks: ["server pass", "word super-secret\n"],
    });

    await process.resolve();
    // The child's exit is what flushes and closes the log file.
    await process.stop();

    // Per-chunk redaction missed the split marker, so the plaintext credential
    // was appended to the log file, which has no read-time pass.
    const logFile = path.join(dataDir, "logs", `opencode-${config.upstreamPort}.log`);
    const written = await readFileEventually(logFile);
    expect(written).toContain("server password [redacted]");
    expect(written).not.toContain("super-secret");
  });

  it("still masks a marker inside a chunk far larger than the carry window", async () => {
    // The boundary scan is given a bounded suffix window, so the decision must
    // not depend on how much output precedes the boundary. A regression here
    // writes the credential to the log file in plaintext.
    const filler = "x".repeat(32 * 1024);
    const { process, config, dataDir } = harness({
      readyMs: 100,
      stderrChunks: [`${filler}server password leaked-secret\n${filler}`],
    });

    await process.resolve();
    await process.stop();

    const logFile = path.join(dataDir, "logs", `opencode-${config.upstreamPort}.log`);
    const written = await readFileEventually(logFile);
    expect(written).toContain("server password [redacted]");
    expect(written).not.toContain("leaked-secret");
    // Nothing before the marker is dropped by bounding the scan window.
    expect(written).toContain("x".repeat(1_000));
  });

  it("masks a marker whose value follows a whitespace run", async () => {
    // The boundary check only inspects a bounded suffix, which has to include the
    // whitespace that introduces the value: a run between the marker and the
    // credential must not fall outside the window.
    const { process, config, dataDir } = harness({
      readyMs: 100,
      stderrChunks: [`server password${" ".repeat(20)}leaked-secret\n`],
    });

    await process.resolve();
    // The child's exit flushes the carried tail and closes the log file.
    await process.stop();

    const logFile = path.join(dataDir, "logs", `opencode-${config.upstreamPort}.log`);
    const written = await readFileEventually(logFile);
    // The mask keeps the marker's own whitespace, so match it rather than the
    // single-space spelling.
    expect(written).toMatch(/server password\s+\[redacted\]/);
    expect(written).not.toContain("leaked-secret");
  });
});

// ------------------------------------------------------------------------ U2 ---

describe("U2 response bodies are cancelled on early-return paths", () => {
  it("cancels the body when /api/event rejects the connection", async () => {
    const fixture = await eventFixture((response) => {
      response.writeHead(401, { "content-type": "application/json" });
      response.write('{"message":"unauthorized"}');
    });

    fixture.hub.start();
    // Two attempts: the hub reconnects to a rejecting upstream forever, so an
    // unread body per attempt would exhaust the descriptor table.
    await waitFor(() => fixture.connectionCount() >= 2);
    expect(fixture.closedCount()).toBeGreaterThanOrEqual(1);
  });

  it("cancels the body the readiness probe never reads", async () => {
    const target = await stallingServer(500, '{"error":"boom"}');
    servers.push(target);
    const { process } = harness({ upstreamUrl: target.url });

    await expect(process.resolve()).rejects.toMatchObject({ code: "upstream_unreachable" });

    // `#probe` classifies on the status alone; without `body.cancel()` the
    // socket stayed open with an unread body.
    await waitFor(() => target.closedCount() >= 1, 1_500);
  });

  it("cancels the body of a 401 from a client call", async () => {
    const target = await stallingServer(401, '{"message":"unauthorized"}');
    servers.push(target);
    const client = clientOver(target.url);

    await expect(client.listModels()).rejects.toMatchObject({ code: "upstream_unauthorized" });

    // The 401 branch threw before `response.text()`, leaving the body unread.
    await waitFor(() => target.closedCount() >= 1, 1_500);
  });
});

// ------------------------------------------------------------------------ U3 ---

describe("U3 spawn error releases the log descriptor and the child entry", () => {
  it("ends the log stream and drops the child from the live set", async () => {
    const create = vi.spyOn(fs, "createWriteStream");
    const { process, children } = harness({ spawnError: "spawn EACCES" });

    await expect(process.resolve()).rejects.toMatchObject({ code: "upstream_unavailable" });

    // A failed spawn emits `error` and `close`, never `exit`: the descriptor
    // used to stay open for the lifetime of the process.
    const stream = create.mock.results[0]?.value as unknown as fs.WriteStream | undefined;
    expect(stream?.writableEnded).toBe(true);

    const child = children[0];
    expect(child).toBeDefined();
    const signalsBefore = child?.signals.length ?? 0;

    // The dead child used to stay in `#liveChildren`, so the exit hook called
    // `kill()` on the stale handle.
    await process.shutdown();
    expect(child?.signals.length).toBe(signalsBefore);
  });
});

// ------------------------------------------------------------------------ U4 ---

describe("U4 a deliberate stop() is not a start failure", () => {
  it("clears the failure bookkeeping so the next resolve is not backed off", async () => {
    const { process, children } = harness({ ready: false, upstreamStartTimeoutMs: 150 });

    await expect(process.resolve()).rejects.toMatchObject({ code: "upstream_unavailable" });
    expect(children).toHaveLength(1);

    await process.stop();

    // The accumulated window used to reject the caller's own next resolve with
    // `retrying in N ms` although nothing had been retried yet.
    const second = await resolveFailure(process);
    expect(second.message).not.toContain("failed to start");
    expect(children).toHaveLength(2);
  });
});

// ------------------------------------------------------------------------ U5 ---

describe("U5 reconnect delay stays inside its documented cap", () => {
  it("clamps the doubling at MAX_RECONNECT_DELAY_MS", async () => {
    const fixture = await eventFixture((response) => {
      response.writeHead(200, { "content-type": "text/event-stream" });
      response.write('data: {"id":"e0","type":"server.connected","data":{}}\n\n');
      // End the body immediately: a flapping upstream.
      setImmediate(() => response.end());
    });

    fixture.hub.start();
    expect(await fixture.hub.ensureConnected(2_000)).toBe(true);

    // 250 + 500 + 1_000 + 2_000 ms of backoff before the value reaches 4_000.
    await waitFor(() => fixture.hub.reconnectDelayMs >= 4_000, 15_000);
    // One more cycle: doubling 4_000 used to produce 8_000, above the cap.
    await waitFor(() => fixture.hub.reconnectDelayMs > 4_000, 15_000);
    expect(fixture.hub.reconnectDelayMs).toBe(5_000);
  });

  it("resets the accumulated delay in stop()", async () => {
    const fixture = await eventFixture((response) => {
      response.writeHead(200, { "content-type": "text/event-stream" });
      response.write('data: {"id":"e0","type":"server.connected","data":{}}\n\n');
      setImmediate(() => response.end());
    });

    fixture.hub.start();
    expect(await fixture.hub.ensureConnected(2_000)).toBe(true);
    await waitFor(() => fixture.hub.reconnectDelayMs >= 500, 5_000);

    await fixture.hub.stop();

    // The delay used to survive `stop()`, so the first turn after a restart
    // waited the accumulated backoff instead of 250 ms.
    expect(fixture.hub.reconnectDelayMs).toBe(250);
  });
});

// ------------------------------------------------------------------------ U8 ---

describe("U8 the entry cap is enforced while loading", () => {
  it("evicts restored records above sessionMaxEntries", () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-cap-"));
    tempDirs.push(dataDir);
    const config = testConfig({ sessionPersist: true, dataDir, sessionMaxEntries: 2 });
    const now = Date.now();
    const records: Record<string, unknown> = {};
    for (let index = 0; index < 5; index += 1) {
      const key = `root-${index}`;
      const sessionId = `ses_${index}`;
      records[`${key}:${sessionId}`] = {
        key,
        sessionId,
        model: "opencode/big-pickle",
        agent: "build",
        prefixHash: "abc",
        deliveredCount: 1,
        createdAt: now,
        lastUsedAt: now - index,
        permissionProfile: "default",
        toolsHash: "none",
        busy: false,
        reusedCount: 0,
      };
    }
    fs.writeFileSync(
      path.join(dataDir, "sessions.json"),
      JSON.stringify({ version: 1, fingerprint: config.instanceId, records }),
      "utf8",
    );

    const sessions = new SessionStore(config, createLogger(config), createMetrics({ enabled: false }));

    // `#load()` used to restore every record and only `commit()` evicted, so the
    // cache stayed above the cap until the next successful turn.
    expect(sessions.size()).toBe(2);
    expect(sessions.list()).toHaveLength(2);
  });
});

// ------------------------------------------------------------------------ U9 ---

describe("U9 the process-exit registry is pruned", () => {
  it("removes the instance on the terminal shutdown path", async () => {
    const { process, children } = harness({ stubborn: true });
    await process.resolve();

    // Drop the handle but keep the child in `#liveChildren`: only the exit path
    // can reap a child that survives every signal.
    process.markStale("test stale server");
    const child = children[0];
    expect(child?.exitCode).toBeNull();

    await process.shutdown();
    const signalsBefore = child?.signals.length ?? 0;
    const hook = exitHook();
    expect(hook).toBeTypeOf("function");

    // The instance used to stay in the static set for the lifetime of the
    // process, so the exit hook kept killing its (already dead) children.
    hook?.();
    expect(child?.signals.length).toBe(signalsBefore);
  });
});

// ----------------------------------------------------------------------- U10 ---

describe("U10 the retained upstream error body is bounded", () => {
  it("truncates the body on ApiError to 500 characters", async () => {
    const server = http.createServer((_request, response) => {
      response.writeHead(500, { "content-type": "application/json" });
      response.end("x".repeat(4_000));
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address() as AddressInfo;
    const close = async (): Promise<void> => {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    };
    servers.push({ close });
    const client = clientOver(`http://127.0.0.1:${address.port}`);

    const error = (await client.listModels().catch((reason: unknown) => reason)) as Error & {
      upstreamBody?: string;
    };

    expect(error.upstreamBody?.length).toBe(500);
  });
});

describe("U7: deriveKey reuses the memoised root message JSON", () => {
  it("hashes exactly the JSON the inline object produced", () => {
    const root: InternalMessage = {
      role: "user",
      text: "Hello",
      attachments: [{ kind: "image", mime: "image/png", data: "AAAA" }],
    };
    const input = {
      key: "",
      fresh: false,
      model: "opencode/seaglass-alpha-free",
      agent: "build",
      variant: "high",
      messages: [root],
      toolsHash: "abc123",
      permissionProfile: "bridge",
    };

    const expected = createHash("sha256")
      .update(
        JSON.stringify({
          model: input.model,
          agent: input.agent,
          variant: input.variant,
          tools: input.toolsHash,
          permissions: input.permissionProfile,
          root,
        }),
      )
      .digest("hex")
      .slice(0, 32);

    expect(deriveKey(input)).toBe(expected);
  });

  it("hashes a missing root message as null", () => {
    const input = {
      key: "",
      fresh: false,
      model: "opencode/seaglass-alpha-free",
      agent: "build",
      messages: [],
      toolsHash: "none",
      permissionProfile: "default",
    };

    const expected = createHash("sha256")
      .update(
        JSON.stringify({
          model: input.model,
          agent: input.agent,
          variant: null,
          tools: input.toolsHash,
          permissions: input.permissionProfile,
          root: null,
        }),
      )
      .digest("hex")
      .slice(0, 32);

    expect(deriveKey(input)).toBe(expected);
  });
});
