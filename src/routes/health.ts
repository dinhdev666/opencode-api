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

  app.get("/ready", async (request, reply) => {
    const status = ctx.upstream.status();
    try {
      await ctx.models.catalog();
      const models = await ctx.models.list();
      return {
        status: "ready",
        service: SERVICE_NAME,
        version: VERSION,
        upstream: {
          ready: true,
          source: status.source ?? null,
          url: status.url ?? null,
          models: models.length,
        },
      };
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      request.log.warn({ err: message }, "readiness probe failed");
      return reply.status(503).send({
        status: "unavailable",
        service: SERVICE_NAME,
        version: VERSION,
        upstream: {
          ready: false,
          source: status.source ?? null,
          url: status.url ?? null,
          error: message,
        },
      });
    }
  });

  // Common alias used by container orchestrators.
  app.get("/healthz", async () => ({ status: "ok", service: SERVICE_NAME, version: VERSION }));
}
