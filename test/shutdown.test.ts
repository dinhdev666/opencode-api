/**
 * Bounded shutdown.
 *
 * A hung `app.close()` (an in-flight SSE, for example) must not stop the gateway
 * from stopping its upstream child, and a second signal must not run the hooks
 * again.
 */
import { describe, expect, it, vi } from "vitest";
import { DEFAULT_DRAIN_MS, shutdown, type ShutdownApp, type ShutdownDeps } from "../src/http/shutdown.js";

interface Stub {
  deps: ShutdownDeps;
  events: ReturnType<typeof vi.fn>;
  sessions: ReturnType<typeof vi.fn>;
  upstream: ReturnType<typeof vi.fn>;
  warnings: string[];
}

function stub(): Stub {
  const events = vi.fn(async () => undefined);
  const sessions = vi.fn(() => undefined);
  const upstream = vi.fn(async () => undefined);
  const warnings: string[] = [];
  const log = {
    info: () => undefined,
    warn: (context: unknown, message?: unknown) => {
      warnings.push(`${String(message)} ${JSON.stringify(context)}`);
    },
    error: () => undefined,
  } as unknown as ShutdownDeps["log"];
  return {
    deps: { log, events: { stop: events }, sessions: { stop: sessions }, upstream: { stop: upstream } },
    events,
    sessions,
    upstream,
    warnings,
  };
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
    expect(s.upstream).toHaveBeenCalledTimes(1);
  });

  it("does not run the stop hooks twice on a double invocation", async () => {
    const s = stub();
    const app = appWith(async () => undefined);

    await shutdown(s.deps, app, 25);
    await shutdown(s.deps, app, 25);

    expect(s.events).toHaveBeenCalledTimes(1);
    expect(s.sessions).toHaveBeenCalledTimes(1);
    expect(s.upstream).toHaveBeenCalledTimes(1);
  });

  it("stops the upstream even when closing the server fails", async () => {
    const s = stub();
    const app = appWith(async () => {
      throw new Error("close failed");
    });

    await shutdown(s.deps, app, 25);

    expect(s.events).toHaveBeenCalledTimes(1);
    expect(s.sessions).toHaveBeenCalledTimes(1);
    expect(s.upstream).toHaveBeenCalledTimes(1);
    expect(s.warnings.some((line) => line.includes("closing the HTTP server failed"))).toBe(true);
  });

  it("keeps a 10 second default drain", () => {
    expect(DEFAULT_DRAIN_MS).toBe(10_000);
  });
});