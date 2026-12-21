/**
 * Bounded process shutdown.
 *
 * Fastify's `close()` waits for in-flight requests, and an SSE completion can
 * hold it open for the whole upstream timeout budget (600 s by default). The
 * drain is therefore bounded: when the deadline expires the remaining
 * connections are force-closed and the stop hooks run anyway, so the spawned
 * `opencode serve` child never outlives the gateway.
 */
import type { FastifyInstance } from "fastify";
import type { Logger } from "../logger.js";

/**
 * Default drain deadline: enough for a normal request, far below any grace
 * period.
 *
 * It is also the default of `Config.drainMs` (`OPENCODE_DRAIN_MS`), so the
 * helper stays usable without a configuration object while
 * `src/index.ts` passes the operator's value through.
 */
export const DEFAULT_DRAIN_MS = 10_000;

/** The context surface `shutdown` needs; structurally satisfied by `AppContext`. */
export interface ShutdownDeps {
  readonly log: Pick<Logger, "info" | "warn" | "error">;
  readonly events: { stop(): Promise<void> };
  readonly sessions: { stop(): void };
  /**
   * `shutdown()` is the terminal variant: it forbids any further upstream spawn.
   * The process-exit path uses it when available and falls back to `stop()`,
   * which stays non-terminal for the admin restart route.
   */
  readonly upstream: { stop(): Promise<void>; shutdown?(): Promise<void> };
  /**
   * Drain controller, when the caller has one.
   *
   * Entering drain mode before the HTTP server closes is what makes `/ready`
   * report `draining:true` during the bounded drain window and lets the
   * `gateway_draining` guard reject new model work on existing keep-alive
   * connections. Optional so the helper stays usable from a bare test stub.
   */
  readonly drain?: { start(now?: number): unknown };
}

/** The app surface `shutdown` needs; structurally satisfied by `FastifyInstance`. */
export type ShutdownApp = Pick<FastifyInstance, "close"> & {
  readonly server?: { closeAllConnections?: () => void };
};

/**
 * Deps objects whose shutdown already ran. The process-level guard in
 * `src/index.ts` stays, and this one keeps the helper itself safe to call from
 * more than one signal path.
 */
const completed = new WeakSet<object>();

/**
 * Stop the gateway within `drainMs`.
 *
 * Order: close the HTTP server (bounded), then the event stream, the session
 * store and the upstream process. A failing hook is logged and does not prevent
 * the hooks after it from running.
 */
export async function shutdown(deps: ShutdownDeps, app: ShutdownApp, drainMs = DEFAULT_DRAIN_MS): Promise<void> {
  if (completed.has(deps)) return;
  completed.add(deps);

  const startedAt = Date.now();
  deps.log.info({ drainMs }, "shutting down");

  startDrain(deps);
  await drain(app, drainMs, deps.log);
  await stop("events", () => deps.events.stop(), deps.log);
  await stop("sessions", async () => {
    deps.sessions.stop();
  }, deps.log);
  await stop("upstream", () => deps.upstream.shutdown?.() ?? deps.upstream.stop(), deps.log);

  deps.log.info({ elapsedMs: Date.now() - startedAt }, "shutdown complete");
}

/** Enter drain mode before the listener closes; never fail the shutdown on it. */
function startDrain(deps: ShutdownDeps): void {
  try {
    deps.drain?.start();
  } catch (error) {
    deps.log.warn(
      { err: error instanceof Error ? error.message : String(error) },
      "starting drain mode failed",
    );
  }
}

/** Race `app.close()` against the drain deadline. */
async function drain(app: ShutdownApp, drainMs: number, log: ShutdownDeps["log"]): Promise<void> {
  // Attach a handler immediately: a rejection after the deadline would otherwise
  // surface as an unhandled rejection.
  const closing = Promise.resolve()
    .then(() => app.close())
    .catch((error: unknown) => {
      log.warn({ err: error instanceof Error ? error.message : String(error) }, "closing the HTTP server failed");
    });

  let timer: NodeJS.Timeout | undefined;
  const deadline = new Promise<void>((resolve) => {
    timer = setTimeout(() => {
      log.warn({ drainMs }, "drain deadline reached; force-closing remaining connections");
      try {
        app.server?.closeAllConnections?.();
      } catch {
        /* the server is already closing */
      }
      resolve();
    }, drainMs);
    timer.unref();
  });

  try {
    await Promise.race([closing, deadline]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

async function stop(name: string, action: () => Promise<void>, log: ShutdownDeps["log"]): Promise<void> {
  try {
    await action();
  } catch (error) {
    log.warn({ hook: name, err: error instanceof Error ? error.message : String(error) }, "shutdown hook failed");
  }
}
