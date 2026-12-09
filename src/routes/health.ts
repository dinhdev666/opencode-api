/**
 * Liveness and readiness probes.
 */
import type { FastifyInstance } from "fastify";
import type { AppContext } from "../context.js";
import { SERVICE_NAME, VERSION } from "../version.js";

/**
 * Why the readiness probe is unavailable, in the order the conditions matter.
 *
 * The catalogue check keeps its original wording so a caller polling `/ready`
 * during a cold start sees the same error it always did.
 */
function readinessError(upstreamReady: boolean, hasCatalog: boolean, eventStreamReady: boolean): string {
  if (!hasCatalog) return "model catalogue is not cached";
  if (!upstreamReady) return "upstream endpoint is not ready";
  if (!eventStreamReady) return "upstream event stream is not connected";
  return "gateway is not ready";
}

export function registerHealthRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.get("/health", async () => ({
    status: "ok",
    service: SERVICE_NAME,
    version: VERSION,
    uptimeSeconds: Math.round(process.uptime()),
    upstream: {
      ready: ctx.upstream.status().ready,
      source: ctx.upstream.status().source ?? null,
    },
  }));

  /**
   * Readiness probe.
   *
   * This route is public and unauthenticated, so it must never trigger upstream
   * work: refreshing the catalogue is the job of `POST /admin/models/refresh`.
   * It only reports the state the gateway already holds.
   */
  app.get("/ready", async (request, reply) => {
    const status = ctx.upstream.status();
    const catalog = ctx.models.cached;
    // Completions cannot succeed while the global event stream is down: the hub
    // is started at boot, so once it is running its connectivity is part of
    // readiness. A hub that was never started (the unit-test harness) does not
    // gate the probe.
    const eventStreamRequired = ctx.events.started;
    const eventStreamReady = !eventStreamRequired || ctx.events.connected;
    // "A model catalogue is already cached" means one a caller can actually use.
    // Past its retention window `ModelRegistry` caches the *empty* answer it last
    // received, and probing only for `catalog !== undefined` then reported
    // `200 {status:"ready", models: 0}` for a gateway on which every completion
    // answers `404 model_not_found` — the exact state a readiness probe exists to
    // keep out of rotation.
    const hasUsableCatalog = catalog !== undefined && catalog.models.length > 0;
    const ready = status.ready && hasUsableCatalog && eventStreamReady;

    if (!ready) {
      request.log.debug(
        { upstreamReady: status.ready, hasCatalog: hasUsableCatalog, eventStreamReady },
        "readiness probe: cached state is not ready",
      );
      return reply.status(503).send({
        status: "unavailable",
        service: SERVICE_NAME,
        version: VERSION,
        upstream: {
          ready: false,
          source: status.source ?? null,
          url: status.url ?? null,
          models: catalog?.models.length ?? 0,
          event_stream: ctx.events.connected,
          error: readinessError(status.ready, hasUsableCatalog, eventStreamReady),
        },
      });
    }

    return {
      status: "ready",
      service: SERVICE_NAME,
      version: VERSION,
      upstream: {
        ready: true,
        source: status.source ?? null,
        url: status.url ?? null,
        models: catalog.models.length,
        event_stream: ctx.events.connected,
      },
    };
  });

  // Common alias used by container orchestrators.
  app.get("/healthz", async () => ({ status: "ok", service: SERVICE_NAME, version: VERSION }));
}