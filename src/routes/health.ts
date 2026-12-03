/**
 * Liveness and readiness probes.
 */
import type { FastifyInstance } from "fastify";
import type { AppContext } from "../context.js";
import { SERVICE_NAME, VERSION } from "../version.js";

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
    const ready = status.ready && catalog !== undefined;

    if (!ready) {
      request.log.debug(
        { upstreamReady: status.ready, hasCatalog: catalog !== undefined },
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
          error: catalog === undefined ? "model catalogue is not cached" : "upstream endpoint is not ready",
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
      },
    };
  });

  // Common alias used by container orchestrators.
  app.get("/healthz", async () => ({ status: "ok", service: SERVICE_NAME, version: VERSION }));
}