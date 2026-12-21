/**
 * Upstream process supervision.
 *
 * The child process is scripted: `FakeChild` reports readiness on stdout exactly
 * like `opencode serve` does, so the real spawn/readiness/exit code paths run
 * without launching the CLI.
 */
import { EventEmitter } from "node:events";
import fs from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { PassThrough, Writable } from "node:stream";
import { describe, expect, it, vi } from "vitest";
import { ApiError } from "../src/errors.js";
import { createLogger, type Logger } from "../src/logger.js";
import { createMetrics, type Metrics } from "../src/metrics/registry.js";
import { OpencodeClient } from "../src/upstream/client.js";
import {
  OutputTail,
  StderrTail,
  UpstreamProcess,
  readinessScans,
  redactUpstreamSecret,
  type ProbeResult,
  type SpawnedChild,
} from "../src/upstream/process.js";
import { testConfig } from "./helpers/context.js";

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

  /** Simulate an unexpected death (no signal from the gateway). */
  crash(): void {
    if (this.exitCode !== null) return;
    this.exitCode = 1;
    this.emit("exit", 1, null);
  }
}

interface Harness {
  process: UpstreamProcess;
  children: FakeChild[];
  metrics: Metrics;
  config: ReturnType<typeof testConfig>;
  log: Logger;
}

interface HarnessOptions {
  /**
   * How long the scripted child waits before reporting readiness.
   * `"never"` simulates a start that hangs until the readiness timeout.
   */
  readyMs?: number | "never";
  /** Write the readiness lines at all (false simulates a failed start). */
  ready?: boolean;
  /** Write this text to stderr right before (or instead of) readiness. */
  stderr?: string;
  /** Write the stderr text in these pieces, as separate chunks. */
  stderrChunks?: string[];
  /** Announce this URL instead of one derived from `--port`. */
  announceUrl?: string;
  upstreamStartTimeoutMs?: number;
  /** Explicit upstream server; bypasses the spawn path. */
  upstreamUrl?: string;
  upstreamPassword?: string;
  /** Override the readiness probe instead of performing a real request. */
  probe?: (endpoint: { url: string; password?: string }) => Promise<ProbeResult>;
  /** Log-file byte cap; `0` disables rotation. */
  upstreamLogMaxBytes?: number;
  /** Log directory root; defaults to the OS temp directory. */
  dataDir?: string;
  /** Keep discovery away from whatever `opencode serve` runs on this machine. */
  discover?: () => Promise<{ url: string; password?: string; source: "env" | "spawned" | "discovered" } | undefined>;
}

/** Counter value for one label set out of `registry.getMetricsAsJSON()`. */
async function counterValue(
  metrics: Metrics,
  name: string,
  labels: Record<string, string>,
): Promise<number> {
  const json = (await metrics.registry.getMetricsAsJSON()) as unknown as Array<{
    name: string;
    values?: Array<{ labels?: Record<string, string>; value: number }>;
  }>;
  const entry = json.find((item) => item.name === name);
  const match = entry?.values?.find((value) =>
    Object.entries(labels).every(([key, expected]) => value.labels?.[key] === expected),
  );
  return match?.value ?? 0;
}

function harness(options: HarnessOptions = {}): Harness {
  const readyMs = options.readyMs ?? 0;
  const children: FakeChild[] = [];
  const config = testConfig({
    dataDir: options.dataDir ?? os.tmpdir(),
    workdir: os.tmpdir(),
    upstreamAutostart: true,
    upstreamStartTimeoutMs: options.upstreamStartTimeoutMs ?? 2_000,
    ...(options.upstreamLogMaxBytes === undefined ? {} : { upstreamLogMaxBytes: options.upstreamLogMaxBytes }),
    ...(options.upstreamUrl === undefined ? {} : { upstreamUrl: options.upstreamUrl }),
    ...(options.upstreamPassword === undefined ? {} : { upstreamPassword: options.upstreamPassword }),
  });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });

  const process = new UpstreamProcess(config, log, metrics, {
    findBinary: () => "/fake/opencode",
    discover: options.discover ?? (async () => undefined),
    ...(options.probe === undefined ? {} : { probe: options.probe }),
    spawn: (_command, args) => {
      const child = new FakeChild(4_000 + children.length);
      children.push(child);
      const port = args[args.indexOf("--port") + 1] ?? "0";
      const url = options.announceUrl ?? `http://127.0.0.1:${port}`;
      for (const piece of options.stderrChunks ?? []) {
        if (piece.length > 0) child.stderr.write(piece);
      }
      if (options.stderr !== undefined) child.stderr.write(options.stderr);
      if (options.ready !== false) {
        const announce = (): void => {
          if (readyMs !== "never") {
            child.stdout.write(`server listening on ${url}\n`);
            child.stdout.write("server password fake-password\n");
          }
        };
        if (readyMs === 0) setImmediate(announce);
        else if (readyMs !== "never") setTimeout(announce, readyMs);
      } else {
        // Fail the start: the child exits before reporting readiness.
        setImmediate(() => child.crash());
      }
      return child as unknown as SpawnedChild;
    },
  });

  return { process, children, metrics, config, log };
}

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 10));

/**
 * Resolve and return the rejection reason.
 *
 * `resolve()` is typed to return an endpoint, so the failure has to be narrowed
 * by hand; every caller asserts on the `ApiError` it carries.
 */
async function resolveFailure(target: UpstreamProcess): Promise<ApiError> {
  return (await target.resolve().catch((reason: unknown) => reason)) as ApiError;
}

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

describe("UpstreamProcess", () => {
  it("terminates the previous server when a respawn replaces it", async () => {
    const { process, children } = harness();

    const first = await process.resolve();
    await process.invalidate("test restart");
    const second = await process.resolve();

    expect(children).toHaveLength(2);
    expect(second.pid).not.toBe(first.pid);
    // The replaced server must not stay alive listening on its port.
    expect(children[0]?.signals).toContain("SIGKILL");
  });

  it("ignores the late exit of a server it no longer tracks", async () => {
    const { process, children } = harness();

    await process.resolve();
    await process.invalidate("test restart");
    await process.resolve();
    await tick(); // the replaced child reports its exit here

    // The stale exit must not clear the tracking of the live replacement.
    expect(process.status().ready).toBe(true);
    await process.stop();
    expect(children[1]?.signals).toContain("SIGTERM");
  });

  it("notices that a server restarted after stop() has died", async () => {
    const { process, children } = harness();

    await process.resolve();
    await process.stop();
    await process.resolve();
    expect(process.status().ready).toBe(true);

    // A restart must re-arm supervision: before the fix `#stopping` stayed set,
    // so this unexpected exit was ignored and the status kept reporting ready.
    children[1]?.crash();
    expect(process.status().ready).toBe(false);
    expect(process.status().lastError).toContain("exited");
  });

  it("kills a stale spawned server and spawns a replacement on the next resolve", async () => {
    const { process, children } = harness();

    const first = await process.resolve();
    expect(process.status().ready).toBe(true);

    process.markStale("hung upstream");

    // A hung spawned server used to keep `ready: true` and be reused forever.
    expect(process.status().ready).toBe(false);
    expect(process.status().lastError).toBe("hung upstream");

    const second = await process.resolve();
    expect(children).toHaveLength(2);
    expect(second.pid).not.toBe(first.pid);
    expect(children[0]?.signals).toContain("SIGKILL");
    expect(process.status().ready).toBe(true);
    expect(process.status().url).toBe(second.url);
  });

  it("does not report a late stale-server exit over the replacement", async () => {
    const { process, children } = harness();
    await process.resolve();
    process.markStale("slow");
    const second = await process.resolve();
    await tick(); // the killed child reports its exit here

    // A successful resolve clears the error; the late exit of the killed child
    // must not clear the tracking of the live replacement.
    expect(process.status().ready).toBe(true);
    expect(process.status().url).toBe(second.url);
    await process.stop();
    expect(children[1]?.signals).toContain("SIGTERM");
  });

  it("refuses to resolve after a terminal shutdown", async () => {
    const { process, children } = harness();

    await process.resolve();
    await process.shutdown();

    // The adopted server is stopped exactly as `stop()` does.
    expect(children[0]?.signals).toContain("SIGTERM");
    expect(process.status().ready).toBe(false);

    // Once terminal, a racing `resolve()` must not start a second server.
    const error = await process.resolve().catch((reason: unknown) => reason);
    expect(error).toBeInstanceOf(ApiError);
    expect((error as ApiError).code).toBe("upstream_unavailable");
    expect((error as Error).message).toBe("upstream is shutting down");
    expect(children).toHaveLength(1);
  });

  it("kills a start that is still in flight when shutdown begins", async () => {
    const { process, children } = harness({ readyMs: 200 });

    const pending = process.resolve();
    // The child exists as soon as `#spawnChild` is called, before readiness.
    expect(children).toHaveLength(1);
    await process.shutdown();

    await expect(pending).rejects.toThrow("upstream is shutting down");
    expect(children[0]?.signals).toContain("SIGKILL");
    expect(process.status().ready).toBe(false);
    expect(children).toHaveLength(1);
  });

  it("kills a child that never reported readiness", async () => {
    const { process, children } = harness({ readyMs: "never" });

    const pending = process.resolve();
    const startedAt = Date.now();
    await process.shutdown();

    // Without the terminal shutdown the pending resolve would only fail at the
    // readiness timeout (2 s here) and the child would keep holding its port.
    expect(Date.now() - startedAt).toBeLessThan(1_500);
    await expect(pending).rejects.toThrow("upstream is shutting down");
    expect(children[0]?.signals).toContain("SIGKILL");
    expect(process.status().ready).toBe(false);
  });

  it("keeps stop() non-terminal so the admin restart path can respawn", async () => {
    const { process, children } = harness();

    await process.resolve();
    await process.invalidate("manual restart requested");
    await process.stop();
    const replacement = await process.resolve();

    expect(children).toHaveLength(2);
    expect(replacement.pid).not.toBe(children[0]?.pid);
    expect(process.status().ready).toBe(true);
  });

  it("backs off after a failed start instead of spawning on every request", async () => {
    const { process, children } = harness({ ready: false, upstreamStartTimeoutMs: 150 });

    await expect(process.resolve()).rejects.toMatchObject({ code: "upstream_unavailable" });
    expect(children).toHaveLength(1);

    // Inside the failure window the next request must fail fast without
    // spawning: a crash-looping binary used to fork one child per request.
    await expect(process.resolve()).rejects.toMatchObject({ code: "upstream_unavailable" });
    await expect(process.resolve()).rejects.toThrow(/failed to start/);
    expect(children).toHaveLength(1);

    // Once the window expires a new attempt is allowed.
    await new Promise((resolve) => setTimeout(resolve, 2_100));
    await expect(process.resolve()).rejects.toMatchObject({ code: "upstream_unavailable" });
    expect(children).toHaveLength(2);
  });

  it("counts an initial start and a stale restart under different reasons", async () => {
    const { process, metrics } = harness();

    await process.resolve();
    expect(await counterValue(metrics, "opencode_api_upstream_restarts_total", { reason: "initial" })).toBe(1);
    expect(await counterValue(metrics, "opencode_api_upstream_restarts_total", { reason: "stale" })).toBe(0);

    process.markStale("hung upstream");
    await process.resolve();
    expect(await counterValue(metrics, "opencode_api_upstream_restarts_total", { reason: "stale" })).toBe(1);
    expect(await counterValue(metrics, "opencode_api_upstream_restarts_total", { reason: "initial" })).toBe(1);

    await process.stop();
    await process.resolve();
    expect(await counterValue(metrics, "opencode_api_upstream_restarts_total", { reason: "restart" })).toBe(1);
  });

  it("stops scanning the child output once readiness is published", async () => {
    const { process, children } = harness();
    await process.resolve();
    const scans = readinessScans.total;
    expect(scans).toBeGreaterThan(0);

    const child = children[0] as FakeChild;
    for (let index = 0; index < 10_000; index += 1) {
      child.stdout.emit("data", `still logging line ${index}\n`);
    }

    // The readiness pattern scan used to run over the whole accumulated output
    // for every chunk, forever; after `settled` no scan may happen at all.
    expect(readinessScans.total).toBe(scans);
  });

  it("keeps the retained stdout/stderr tail bounded", () => {
    const tail = new OutputTail(64);
    for (let index = 0; index < 10_000; index += 1) tail.push(`chunk ${index} `);
    // Only the last 64 characters are retained, so the readiness scan stays O(1)
    // instead of joining an ever-growing array.
    expect(tail.length).toBe(64);
    expect(tail.text.endsWith(" ")).toBe(true);

    const stderr = new StderrTail(4);
    for (let index = 0; index < 10; index += 1) stderr.push(`line ${index}\n`);
    expect(stderr.lines).toEqual(["line 6", "line 7", "line 8", "line 9"]);
  });

  it("clamps an unterminated stderr line and keeps the ring working", () => {
    // `docs/ARCHITECTURE.md` §4.3 promises only the last ≤ 50 stderr lines; the
    // partial (unterminated) line is clamped to the last 8 KiB.
    const PARTIAL_CAP = 8 * 1024;
    const stderr = new StderrTail(3);

    // 1 MiB with no newline used to be retained whole, and every later chunk
    // cost O(partial) to concatenate and split.
    stderr.push("x".repeat(1024 * 1024));
    stderr.push("tail-marker\n");

    expect(stderr.lines).toHaveLength(1);
    // Under the old code this line was ~1 MiB long.
    expect(stderr.lines[0]?.length).toBeLessThanOrEqual(PARTIAL_CAP);
    // The tail of the over-long line is kept, not its head.
    expect(stderr.lines[0]?.endsWith("tail-marker")).toBe(true);

    // A chatty child cannot grow the partial buffer chunk by chunk either: 500
    // further chunks without a newline still produce one bounded line.
    for (let index = 0; index < 500; index += 1) stderr.push("y".repeat(1024));
    stderr.push("\n");
    expect(stderr.lines).toHaveLength(2);
    expect(stderr.lines[1]?.length).toBeLessThanOrEqual(PARTIAL_CAP);

    // The ring still works after the clamp.
    for (let index = 0; index < 10; index += 1) stderr.push(`line ${index}\n`);
    expect(stderr.lines).toEqual(["line 7", "line 8", "line 9"]);
  });

  it("keeps the complete lines of one large chunk instead of dropping them", () => {
    // Clamping before splitting discarded every complete line a burst carried,
    // so a crash dump larger than the partial cap reached `/admin/status` as a
    // single truncated blob.
    const stderr = new StderrTail(50);
    const burst = Array.from({ length: 100 }, (_, index) => `burst line ${index}`).join("\n");
    stderr.push(`${burst}\n${"z".repeat(1024 * 1024)}`);

    expect(stderr.lines.length).toBeGreaterThan(10);
    expect(stderr.lines).toContain("burst line 99");
    // The unterminated tail is still clamped rather than retained whole.
    expect(stderr.lines.every((line) => line.length <= 8 * 1024)).toBe(true);
  });

  it("drops the instance from the exit-hook registry once its child is gone", async () => {
    // The registry exists so a process that builds many gateways installs exactly
    // one exit listener; an instance with no live child has nothing left to kill
    // and must not be retained (it holds the config, logger, metrics and tail).
    const before = UpstreamProcess.liveInstanceCount;
    const { process } = harness();

    await process.resolve();
    expect(UpstreamProcess.liveInstanceCount).toBeGreaterThan(before);

    await process.stop();
    // The child's `exit` event is what releases the instance.
    for (let attempt = 0; attempt < 50 && UpstreamProcess.liveInstanceCount !== before; attempt += 1) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    expect(UpstreamProcess.liveInstanceCount).toBe(before);
  });

  it("keeps a real line when a burst ends with many blank lines", () => {
    // The walk budget used to count segments, but `#append` drops empty ones, so
    // a run of blank lines could exhaust it before reaching a line that was
    // complete in the same chunk.
    const stderr = new StderrTail(50);
    stderr.push(`real line\n${"\n".repeat(51)}`);

    expect(stderr.lines).toContain("real line");
    expect(stderr.lines.every((line) => line.length > 0)).toBe(true);
  });

  it("exposes the child's recent stderr through status()", async () => {
    const { process } = harness({ ready: false, stderr: "provider config invalid\ntoken missing\n" });

    await expect(process.resolve()).rejects.toMatchObject({ code: "upstream_unavailable" });
    expect(process.status().stderrTail).toEqual(["provider config invalid", "token missing"]);

    // The tail is bounded: only the newest lines survive a chatty child.
    const stderr = new StderrTail(3);
    for (let index = 0; index < 10; index += 1) stderr.push(`line ${index}\n`);
    expect(stderr.lines).toEqual(["line 7", "line 8", "line 9"]);
  });
});

// ------------------------------------------------------------------- SEC-01 ---

describe("redactUpstreamSecret", () => {
  it("masks the password marker and a leaked Basic credential, and nothing else", () => {
    expect(redactUpstreamSecret("server password super-secret")).toBe("server password [redacted]");
    expect(redactUpstreamSecret("Server Password  hunter2\n")).toBe("Server Password  [redacted]\n");
    expect(redactUpstreamSecret("Authorization: Basic b3BlbmNvZGU6aHVudGVyMg==")).toBe(
      "Authorization: Basic [redacted]",
    );
    // Ordinary diagnostics stay verbatim: masking must be narrow.
    expect(redactUpstreamSecret("server listening on http://127.0.0.1:20124")).toBe(
      "server listening on http://127.0.0.1:20124",
    );
    expect(redactUpstreamSecret("authorization: Bearer abc.def")).toBe("authorization: Bearer abc.def");
    expect(redactUpstreamSecret("warn: slow provider")).toBe("warn: slow provider");
  });
});

describe("UpstreamProcess credential exposure (SEC-01)", () => {
  it("redacts the password from the log file, the spawn error and status()", async () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-redact-"));
    const { process, config } = harness({
      dataDir,
      ready: false,
      stderr: "server password super-secret\nstartup failed\n",
    });

    const error = await resolveFailure(process);

    // The readiness failure travels into the caller-visible error body.
    expect(error.message).toContain("server password [redacted]");
    expect(error.message).not.toContain("super-secret");
    expect(process.status().stderrTail).toEqual(["server password [redacted]", "startup failed"]);

    const logFile = path.join(dataDir, "logs", `opencode-${config.upstreamPort}.log`);
    const written = await readFileEventually(logFile);
    expect(written).toContain("server password [redacted]");
    expect(written).not.toContain("super-secret");
  });

  it("masks a marker split across two chunks on read", async () => {
    // Push-time redaction cannot see a marker split across chunks; the
    // `status()` pass is the boundary that catches it.
    const { process } = harness({
      ready: false,
      stderrChunks: ["server pass", "word super-secret\n"],
      upstreamStartTimeoutMs: 200,
    });

    await expect(process.resolve()).rejects.toMatchObject({ code: "upstream_unavailable" });
    expect(process.status().stderrTail).toEqual(["server password [redacted]"]);
    expect(JSON.stringify(process.status().stderrTail)).not.toContain("super-secret");
  });
});

// ------------------------------------------------------------------- COR-08 ---

describe("UpstreamProcess log destination failures (COR-08)", () => {
  it("survives a child log file that cannot be opened", async () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-logfail-"));
    const logs = path.join(dataDir, "logs");
    // A directory where the log file belongs: `createWriteStream` emits 'error'
    // asynchronously, and with no listener that used to abort the process.
    fs.mkdirSync(path.join(logs, `opencode-${testConfig().upstreamPort}.log`), { recursive: true });

    const { process, children, log } = harness({ dataDir });
    const warn = vi.spyOn(log, "warn");

    const endpoint = await process.resolve();
    await tick();

    expect(endpoint.url).toContain("http://127.0.0.1:");
    expect(process.status().ready).toBe(true);
    const logged = warn.mock.calls.filter((call) => String(call[1]).includes("could not write the OpenCode server log"));
    expect(logged).toHaveLength(1);

    // Later writes are gated on the failure flag and must not throw either.
    expect(() => children[0]?.stdout.emit("data", "still alive\n")).not.toThrow();
    expect(() => children[0]?.stderr.emit("data", "warn: after failure\n")).not.toThrow();
    expect(process.status().stderrTail).toContain("warn: after failure");
    await process.stop();
  });
});

// ------------------------------------------------------------------- COR-09 ---

describe("UpstreamProcess.reprobe (COR-09)", () => {
  it("re-publishes the same child when the remembered endpoint answers", async () => {
    let probe: ProbeResult = "ok";
    const { process, children } = harness({ probe: async () => probe });

    const first = await process.resolve();
    process.reprobe("Upstream request timed out: test");

    const again = await process.resolve();

    // A timeout must not kill the shared server: every in-flight turn of every
    // caller would fail with it.
    expect(children).toHaveLength(1);
    expect(children[0]?.signals ?? []).not.toContain("SIGKILL");
    expect(again.url).toBe(first.url);
    expect(again.pid).toBe(first.pid);
    expect(process.status().ready).toBe(true);
  });

  it("keeps the re-probe alive across a second timeout before the next resolve", async () => {
    // Two requests can time out before anything calls `resolve()` again. The
    // second one must not cancel the first one's re-verification, or the spawn
    // path would SIGKILL the child the first timeout deliberately spared.
    const { process, children } = harness({ probe: async () => "ok" });

    const first = await process.resolve();
    process.reprobe("Upstream request timed out: first");
    process.reprobe("Upstream request timed out: second");

    const again = await process.resolve();

    expect(children).toHaveLength(1);
    expect(children[0]?.signals ?? []).not.toContain("SIGKILL");
    expect(again.pid).toBe(first.pid);
  });

  it("replaces the child when the re-probe no longer answers", async () => {
    let probe: ProbeResult = "ok";
    const { process, children } = harness({ probe: async () => probe });

    const first = await process.resolve();
    expect(children).toHaveLength(1);

    probe = "absent";
    process.reprobe("Upstream request timed out: throw");

    const second = await process.resolve();

    expect(children).toHaveLength(2);
    expect(children[0]?.signals).toContain("SIGKILL");
    expect(second.pid).not.toBe(first.pid);
    expect(process.status().ready).toBe(true);
  });

  it("keeps the spawned server alive across a real client timeout", async () => {
    const server = http.createServer(() => {
      /* deliberately never answers: the client must time out */
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as AddressInfo;
    const url = `http://127.0.0.1:${port}`;

    try {
      const { process, children, config, log, metrics } = harness({
        announceUrl: url,
        probe: async (endpoint) => (endpoint.url === url ? "ok" : "absent"),
      });
      const client = new OpencodeClient(process, config, log, metrics, { catalogueTimeoutMs: 150 });

      await expect(client.listModels()).rejects.toMatchObject({ code: "upstream_timeout" });
      // The timeout only marked the endpoint for re-verification.
      expect(children[0]?.signals ?? []).not.toContain("SIGKILL");
      expect(process.status().ready).toBe(false);

      const republished = await process.resolve();
      expect(republished.url).toBe(url);
      expect(children).toHaveLength(1);
    } finally {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("clears the re-probe request on stop()", async () => {
    const { process, children } = harness();

    await process.resolve();
    process.reprobe("Upstream request timed out: stop");
    await process.stop();
    await process.resolve();

    // `stop()` drops the child, so the remembered endpoint is gone and the next
    // resolve must spawn rather than re-verify anything.
    expect(children).toHaveLength(2);
    expect(process.status().ready).toBe(true);
  });
});

// ------------------------------------------------------------------- COR-10 ---

describe("UpstreamProcess signal-equivalent shutdown during a cold start (COR-10)", () => {
  it("kills the child it already spawned when the shared shutdown path runs", async () => {
    const { process, children } = harness({ readyMs: 5_000 });

    const pending = process.resolve();
    expect(children).toHaveLength(1);

    // The signal handlers registered before the warm-up call exactly this.
    await process.shutdown();

    await expect(pending).rejects.toThrow("upstream is shutting down");
    expect(children[0]?.signals).toContain("SIGKILL");
    expect(process.status().ready).toBe(false);
  });
});

// ------------------------------------------------------------------- COR-11 ---

describe("UpstreamProcess.stop during a pending start (COR-11)", () => {
  it("interrupts a start that has not been adopted yet and stays non-terminal", async () => {
    const { process, children } = harness({ readyMs: 300 });

    const pending = process.resolve();
    expect(children).toHaveLength(1);
    await process.stop();

    // The child was inside its readiness window; without the fix it was adopted
    // afterwards as if it were the replacement server. The resolve now fails
    // because the stop won the race (before the fix: because readiness never came).
    expect(children[0]?.signals).toContain("SIGKILL");
    await expect(pending).rejects.toThrow(/readiness|OpenCode server|stopped/);
    expect(process.status().ready).toBe(false);

    // `stop()` stays non-terminal: the instance is not marked terminal, so the
    // next resolve is an ordinary attempt (here bounded by the failed-start
    // backoff the interrupted start armed) and never the shutdown error.
    const followUp = await resolveFailure(process);
    expect(followUp).toBeInstanceOf(ApiError);
    expect(followUp.code).toBe("upstream_unavailable");
    expect(followUp.message).not.toContain("shutting down");
  });

  it("does not publish an endpoint when a discovery result races a stop", async () => {
    let release!: (value: undefined) => void;
    const gate = new Promise<undefined>((resolve) => {
      release = resolve;
    });
    const { process } = harness({
      // The spawn fails, so the resolve reaches the discovery path and parks.
      ready: false,
      discover: async () => {
        await gate;
        return { url: "http://127.0.0.1:1", password: "p", source: "discovered" as const };
      },
    });

    const pending = process.resolve();
    // Let the spawn failure settle into the gated discovery call.
    await new Promise((resolve) => setImmediate(resolve));
    const stopping = process.stop();
    release(undefined);
    await stopping;

    // Without the stop-generation guard the interrupted resolve fell through to
    // discovery, published the endpoint and left `status().ready` true after an
    // operator stop.
    await expect(pending).rejects.toBeInstanceOf(ApiError);
    expect(process.status().ready).toBe(false);
  });

  it("backs off instead of re-probing a dead configured upstream on every resolve", async () => {
    const probes: string[] = [];
    const { process } = harness({
      upstreamUrl: "http://127.0.0.1:9",
      probe: async (endpoint) => {
        probes.push(endpoint.url);
        return "absent";
      },
    });

    await expect(process.resolve()).rejects.toMatchObject({ code: "upstream_unreachable" });
    // Inside the backoff window the next attempt fails fast instead of paying a
    // fresh probe: a dying `OPENCODE_SERVER_URL` used to cost one per request.
    await expect(process.resolve()).rejects.toMatchObject({ code: "upstream_unavailable" });
    expect(probes).toHaveLength(1);
  });
});

// ------------------------------------------------------------------- COR-12 ---

describe("UpstreamProcess readiness probe (COR-12)", () => {
  /** Serve exactly one canned response for every `GET /api/model`. */
  async function canned(status: number, body = "{}"): Promise<{ url: string; close: () => Promise<void> }> {
    const server = http.createServer((_request, response) => {
      response.writeHead(status, { "content-type": "application/json" });
      response.end(body);
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as AddressInfo;
    return {
      url: `http://127.0.0.1:${port}`,
      close: async () => {
        server.closeAllConnections();
        await new Promise<void>((resolve) => server.close(() => resolve()));
      },
    };
  }

  it("reports 401 as upstream_unauthorized instead of unreachable", async () => {
    const target = await canned(401, '{"error":"unauthorized"}');
    try {
      const { process } = harness({ upstreamUrl: target.url });
      const error = await resolveFailure(process);

      expect(error).toBeInstanceOf(ApiError);
      expect(error.code).toBe("upstream_unauthorized");
      expect(error.status).toBe(503);
      expect(error.message).toContain("OPENCODE_SERVER_PASSWORD");
      expect(error.message).not.toContain("not reachable");
      expect(process.status().ready).toBe(false);
    } finally {
      await target.close();
    }
  });

  it("keeps a 400 challenge reachable", async () => {
    const target = await canned(400, '{"error":"bad request"}');
    try {
      const { process } = harness({ upstreamUrl: target.url });
      const endpoint = await process.resolve();
      expect(endpoint.url).toBe(target.url);
      expect(process.status().ready).toBe(true);
    } finally {
      await target.close();
    }
  });

  it("publishes any reachable service answering 200, unchanged", async () => {
    const target = await canned(200, '{"unrelated":true}');
    try {
      const { process } = harness({ upstreamUrl: target.url });
      const endpoint = await process.resolve();
      expect(endpoint.url).toBe(target.url);
    } finally {
      await target.close();
    }
  });

  it("maps an absent endpoint to upstream_unreachable", async () => {
    const target = await canned(500, "boom");
    try {
      const { process } = harness({ upstreamUrl: target.url });
      const error = await resolveFailure(process);
      expect(error.code).toBe("upstream_unreachable");
      expect(error.message).toContain("is not reachable");
    } finally {
      await target.close();
    }
  });
});

// -------------------------------------------------------------------- B-04 ---

describe("UpstreamProcess endpoint generations (B-04)", () => {
  it("ignores a late markStale from an endpoint that was already replaced", async () => {
    const { process, children } = harness();

    const first = await process.resolve();
    expect(typeof first.generation).toBe("number");
    // The first endpoint failed: the process publishes a replacement.
    process.markStale("first endpoint died", first.generation);
    const second = await process.resolve();
    expect(second.generation).not.toBe(first.generation);
    expect(children).toHaveLength(2);

    // A request that was still talking to the old endpoint now fails. It must
    // not SIGKILL the healthy replacement every other turn is using.
    process.markStale("late failure from the old endpoint", first.generation);

    expect(children[1]?.signals ?? []).not.toContain("SIGKILL");
    expect(process.status().ready).toBe(true);
    expect(process.status().pid).toBe(second.pid);
    expect(children).toHaveLength(2);
  });

  it("ignores a late reprobe from an endpoint that was already replaced", async () => {
    const { process, children } = harness({ probe: async () => "ok" });

    const first = await process.resolve();
    await process.invalidate("operator restart");
    const second = await process.resolve();
    expect(children).toHaveLength(2);

    // A timeout on the old endpoint must not unpublish the replacement.
    process.reprobe("late timeout from the old endpoint", first.generation);

    expect(process.status().ready).toBe(true);
    expect(process.status().pid).toBe(second.pid);
    expect(children).toHaveLength(2);
  });

  it("still honours an unscoped lifecycle call from a legacy caller", async () => {
    const { process, children } = harness();

    const first = await process.resolve();
    process.markStale("unscoped failure");

    expect(children[0]?.signals).toContain("SIGKILL");
    const second = await process.resolve();
    expect(second.pid).not.toBe(first.pid);
  });
});

// -------------------------------------------------------------------- B-14 ---

describe("UpstreamProcess.reprobe for discovered endpoints (B-14)", () => {
  it("re-probes the remembered discovered service instead of spawning again", async () => {
    const probes: string[] = [];
    let discoveries = 0;
    const discovered = {
      url: "http://127.0.0.1:20999",
      password: "discovered-password",
      source: "discovered" as const,
      pid: process.pid,
    };
    const { process: upstream, children } = harness({
      ready: false,
      discover: async () => {
        discoveries += 1;
        return discovered;
      },
      probe: async (endpoint) => {
        probes.push(endpoint.url);
        return endpoint.url === discovered.url ? "ok" : "absent";
      },
    });

    const first = await upstream.resolve();
    expect(first.url).toBe(discovered.url);
    expect(children).toHaveLength(1);
    expect(discoveries).toBe(1);

    // A timeout only drops the published endpoint; the next resolve must
    // cheaply re-verify the discovered service it already knows.
    upstream.reprobe("Upstream request timed out: discovered");
    const again = await upstream.resolve();

    expect(again.url).toBe(discovered.url);
    expect(again.password).toBe("discovered-password");
    expect(probes).toEqual([discovered.url]);
    // Without the remembered endpoint the spawn path ran again and discovered
    // the same service a second time.
    expect(children).toHaveLength(1);
    expect(discoveries).toBe(1);
  });
});

// -------------------------------------------------------------------- I-05 ---

/** A log stream that can hold one write pending to model a slow disk. */
class BlockingLogStream extends Writable {
  block = false;
  readonly chunks: string[] = [];
  #pending?: (error?: Error | null) => void;

  constructor() {
    super({ highWaterMark: 1 });
  }

  override _write(chunk: Buffer | string, _encoding: BufferEncoding, callback: (error?: Error | null) => void): void {
    this.chunks.push(chunk.toString());
    if (this.block) this.#pending = callback;
    else callback();
  }

  release(): void {
    const pending = this.#pending;
    this.#pending = undefined;
    pending?.();
  }
}

describe("UpstreamProcess log rotation (I-05)", () => {
  it("opens the replacement stream only after the old one has closed and keeps queued output in order", async () => {
    const originalCreate = fs.createWriteStream.bind(fs);
    const created: fs.WriteStream[] = [];
    const previousClosed: Array<boolean | undefined> = [];
    const spy = vi.spyOn(fs, "createWriteStream").mockImplementation(((
      file: fs.PathLike,
      options?: Parameters<typeof fs.createWriteStream>[1],
    ) => {
      previousClosed.push(created.at(-1)?.closed);
      const stream = originalCreate(file, typeof options === "string" ? { encoding: options } : options);
      created.push(stream);
      return stream;
    }) as unknown as typeof fs.createWriteStream);

    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-rotate-"));
    // Readiness lines are redacted before they are measured: 43 + 27 bytes.
    // `old-line\n` fits under the cap, `new-line\n` crosses it.
    const { process, children } = harness({ dataDir, upstreamLogMaxBytes: 80 });
    try {
      await process.resolve();
      await tick();
      const child = children[0];
      expect(child).toBeDefined();
      const logFile = path.join(dataDir, "logs", `opencode-${testConfig().upstreamPort}.log`);

      child?.stdout.emit("data", "old-line\n");
      // Crosses the 12-byte cap: rotation starts.
      child?.stdout.emit("data", "new-line\n");
      // Emitted while the old stream is still closing: must be queued, not lost.
      child?.stdout.emit("data", "after\n");

      for (let attempt = 0; attempt < 100 && created.length < 2; attempt += 1) await tick();
      expect(created.length).toBeGreaterThanOrEqual(2);
      // The replacement used to be opened with "w" while the old stream was
      // still flushing, so old buffered bytes could land after the truncation.
      expect(previousClosed[1]).toBe(true);

      let content = "";
      for (let attempt = 0; attempt < 100; attempt += 1) {
        content = fs.existsSync(logFile) ? fs.readFileSync(logFile, "utf8") : "";
        if (content.includes("after")) break;
        await tick();
      }
      expect(content).toContain("new-line");
      expect(content).toContain("after");
      expect(content).not.toContain("old-line");
    } finally {
      await process.stop();
      spy.mockRestore();
      fs.rmSync(dataDir, { recursive: true, force: true });
    }
  });

  it("pauses the child output while the log stream is backed up and resumes on drain", async () => {
    const stream = new BlockingLogStream();
    const spy = vi
      .spyOn(fs, "createWriteStream")
      .mockReturnValue(stream as unknown as fs.WriteStream);
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-backpressure-"));
    const { process, children } = harness({ dataDir, upstreamLogMaxBytes: 0 });
    try {
      await process.resolve();
      await tick();
      const child = children[0];
      expect(child).toBeDefined();
      stream.block = true;

      child?.stdout.emit("data", "a line while the disk is slow\n");

      // `write()` returned false. Without pausing the pipe the child keeps
      // writing into an ever-growing in-process buffer.
      expect(child?.stdout.isPaused()).toBe(true);
      stream.release();
      for (let attempt = 0; attempt < 100 && child?.stdout.isPaused() !== false; attempt += 1) await tick();
      expect(child?.stdout.isPaused()).toBe(false);
    } finally {
      stream.release();
      await process.stop();
      spy.mockRestore();
      fs.rmSync(dataDir, { recursive: true, force: true });
    }
  });
});
