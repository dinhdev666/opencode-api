/**
 * Bounded shutdown.
 *
 * A hung `app.close()` (an in-flight SSE, for example) must not stop the gateway
 * from stopping its upstream child, and a second signal must not run the hooks
 * again.
 */
import { readFileSync } from "node:fs";
import { describe, expect, it, vi } from "vitest";
import { DEFAULT_DRAIN_MS, shutdown, type ShutdownApp, type ShutdownDeps } from "../src/http/shutdown.js";
import { buildServer } from "../src/server.js";
import { createTestContext } from "./helpers/context.js";

interface Stub {
  deps: ShutdownDeps;
  events: ReturnType<typeof vi.fn>;
  sessions: ReturnType<typeof vi.fn>;
  upstreamStop: ReturnType<typeof vi.fn>;
  upstreamShutdown: ReturnType<typeof vi.fn>;
  warnings: string[];
}

function stub(): Stub {
  const events = vi.fn(async () => undefined);
  const sessions = vi.fn(() => undefined);
  const upstreamStop = vi.fn(async () => undefined);
  const upstreamShutdown = vi.fn(async () => undefined);
  const warnings: string[] = [];
  const log = {
    info: () => undefined,
    warn: (context: unknown, message?: unknown) => {
      warnings.push(`${String(message)} ${JSON.stringify(context)}`);
    },
    error: () => undefined,
  } as unknown as ShutdownDeps["log"];
  const upstream: ShutdownDeps["upstream"] = {
    stop: upstreamStop,
    shutdown: upstreamShutdown,
  };
  return {
    deps: {
      log,
      events: { stop: events },
      sessions: { stop: sessions },
      upstream,
    },
    events,
    sessions,
    upstreamStop,
    upstreamShutdown,
    warnings,
  };
}

/**
 * The process-exit path must use the terminal `shutdown()`, not the
 * non-terminal `stop()` that `POST /admin/upstream/restart` relies on.
 */
function expectUpstreamHookCalledOnce(s: Stub): void {
  expect(s.upstreamShutdown).toHaveBeenCalledTimes(1);
  expect(s.upstreamStop).not.toHaveBeenCalled();
}

function appWith(close: () => Promise<void>, forceClose?: () => void): ShutdownApp {
  const app: { close: () => Promise<void>; server?: { closeAllConnections?: () => void } } = { close };
  if (forceClose) app.server = { closeAllConnections: forceClose };
  return app as ShutdownApp;
}

describe("shutdown", () => {
  it("resolves within the drain deadline when app.close() never settles", async () => {
    const s = stub();
    const forceClose = vi.fn();
    const never = new Promise<void>(() => undefined);

    const startedAt = Date.now();
    await shutdown(s.deps, appWith(() => never, forceClose), 25);

    expect(Date.now() - startedAt).toBeLessThan(1_000);
    expect(forceClose).toHaveBeenCalledTimes(1);
    expect(s.events).toHaveBeenCalledTimes(1);
    expect(s.sessions).toHaveBeenCalledTimes(1);
    expectUpstreamHookCalledOnce(s);
  });

  it("does not run the stop hooks twice on a double invocation", async () => {
    const s = stub();
    const app = appWith(async () => undefined);

    await shutdown(s.deps, app, 25);
    await shutdown(s.deps, app, 25);

    expect(s.events).toHaveBeenCalledTimes(1);
    expect(s.sessions).toHaveBeenCalledTimes(1);
    expectUpstreamHookCalledOnce(s);
  });

  it("stops the upstream even when closing the server fails", async () => {
    const s = stub();
    const app = appWith(async () => {
      throw new Error("close failed");
    });

    await shutdown(s.deps, app, 25);

    expect(s.events).toHaveBeenCalledTimes(1);
    expect(s.sessions).toHaveBeenCalledTimes(1);
    expectUpstreamHookCalledOnce(s);
    expect(s.warnings.some((line) => line.includes("closing the HTTP server failed"))).toBe(true);
  });

  it("keeps a 10 second default drain", () => {
    expect(DEFAULT_DRAIN_MS).toBe(10_000);
  });

  it("uses the configured drain bound at the entry point", () => {
    // The drain was the only request-path budget held in a module constant, so an
    // operator could not shorten it for a supervised deployment. The entry point
    // must pass `Config.drainMs` (OPENCODE_DRAIN_MS) instead of the constant.
    const source = readFileSync(new URL("../src/index.ts", import.meta.url), "utf8");
    expect(source).toContain("performShutdown(ctx, app, config.drainMs)");
  });

  it("resolves for an app that never called listen() and still stops the upstream", async () => {
    const s = stub();
    // A signal handled between `buildServer()` and `app.listen()` (the cold-start
    // window COR-10 covers) must still reach every stop hook instead of hanging
    // on the drain.
    const app = await buildServer(createTestContext());
    try {
      await expect(shutdown(s.deps, app, 25)).resolves.toBeUndefined();

      expect(s.events).toHaveBeenCalledTimes(1);
      expect(s.sessions).toHaveBeenCalledTimes(1);
      expectUpstreamHookCalledOnce(s);
    } finally {
      // Harmless if `shutdown()` already closed it.
      await app.close().catch(() => undefined);
    }
  });
});