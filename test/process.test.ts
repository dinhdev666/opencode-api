/**
 * Upstream process supervision.
 *
 * The child process is scripted: `FakeChild` reports readiness on stdout exactly
 * like `opencode serve` does, so the real spawn/readiness/exit code paths run
 * without launching the CLI.
 */
import { EventEmitter } from "node:events";
import os from "node:os";
import { PassThrough } from "node:stream";
import { describe, expect, it } from "vitest";
import { ApiError } from "../src/errors.js";
import { createLogger } from "../src/logger.js";
import { createMetrics, type Metrics } from "../src/metrics/registry.js";
import {
  OutputTail,
  StderrTail,
  UpstreamProcess,
  readinessScans,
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
  upstreamStartTimeoutMs?: number;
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
    dataDir: os.tmpdir(),
    workdir: os.tmpdir(),
    upstreamAutostart: true,
    upstreamStartTimeoutMs: options.upstreamStartTimeoutMs ?? 2_000,
  });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });

  const process = new UpstreamProcess(config, log, metrics, {
    findBinary: () => "/fake/opencode",
    discover: options.discover ?? (async () => undefined),
    spawn: (_command, args) => {
      const child = new FakeChild(4_000 + children.length);
      children.push(child);
      const port = args[args.indexOf("--port") + 1] ?? "0";
      if (options.stderr !== undefined) child.stderr.write(options.stderr);
      if (options.ready !== false) {
        const announce = (): void => {
          if (readyMs !== "never") {
            child.stdout.write(`server listening on http://127.0.0.1:${port}\n`);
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

  return { process, children, metrics };
}

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 10));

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