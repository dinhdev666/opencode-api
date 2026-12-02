/**
 * Prometheus scrape endpoint.
 */
import type { FastifyInstance } from "fastify";
import type { AppContext } from "../context.js";

export function registerMetricsRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.get("/metrics", async (_request, reply) => {
    if (!ctx.config.metricsEnabled) {
      return reply.status(404).send({ error: { message: "Metrics are disabled.", type: "invalid_request_error", code: "metrics_disabled", param: null } });
    }
    const body = await ctx.metrics.registry.metrics();
    return reply.header("content-type", ctx.metrics.registry.contentType).send(body);
  });
}
