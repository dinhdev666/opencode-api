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
import { createLogger } from "../src/logger.js";
import { createMetrics } from "../src/metrics/registry.js";
import { UpstreamProcess, type SpawnedChild } from "../src/upstream/process.js";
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
}

function harness(): Harness {
  const children: FakeChild[] = [];
  const config = testConfig({
    dataDir: os.tmpdir(),
    workdir: os.tmpdir(),
    upstreamAutostart: true,
    upstreamStartTimeoutMs: 2_000,
  });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });

  const process = new UpstreamProcess(config, log, metrics, {
    findBinary: () => "/fake/opencode",
    spawn: (_command, args) => {
      const child = new FakeChild(4_000 + children.length);
      children.push(child);
      const port = args[args.indexOf("--port") + 1] ?? "0";
      setImmediate(() => {
        child.stdout.write(`server listening on http://127.0.0.1:${port}\n`);
        child.stdout.write("server password fake-password\n");
      });
      return child as unknown as SpawnedChild;
    },
  });

  return { process, children };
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
});