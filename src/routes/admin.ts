/**
 * Operational endpoints. Handy for debugging a deployment without shell access.
 */
import type { FastifyInstance } from "fastify";
import type { AppContext } from "../context.js";
import { SERVICE_NAME, VERSION } from "../version.js";

export function registerAdminRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.get("/admin/status", async () => {
    const upstream = ctx.upstream.status();
    const catalog = ctx.models.cached;
    return {
      service: SERVICE_NAME,
      version: VERSION,
      uptimeSeconds: Math.round(process.uptime()),
      config: {
        workdir: ctx.config.workdir,
        defaultAgent: ctx.config.agent,
        sessionCache: ctx.config.sessionCacheEnabled,
        sessionTtlMs: ctx.config.sessionTtlMs,
        allowLocalFiles: ctx.config.allowLocalFiles,
        reasoningDefault: ctx.config.reasoningDefault,
        exposeNativeTools: ctx.config.exposeNativeTools,
      },
      upstream: {
        ...upstream,
        binary: upstream.binary ?? null,
      },
      models: {
        cached: catalog?.models.length ?? 0,
        agents: catalog?.agents.length ?? 0,
        fetchedAt: catalog ? new Date(catalog.fetchedAt).toISOString() : null,
      },
      sessions: {
        entries: ctx.sessions.size(),
      },
    };
  });

  app.post("/admin/models/refresh", async () => {
    const catalog = await ctx.models.catalog(true);
    return {
      refreshedAt: new Date(catalog.fetchedAt).toISOString(),
      models: catalog.models.length,
      providers: catalog.providers.map((provider) => provider.id),
      agents: catalog.agents.map((agent) => agent.id),
    };
  });

  app.get("/admin/sessions", async () => ({
    count: ctx.sessions.size(),
    sessions: ctx.sessions.list().map((record) => ({
      key: record.key,
      sessionId: record.sessionId,
      model: record.model,
      agent: record.agent,
      variant: record.variant ?? null,
      deliveredCount: record.deliveredCount,
      reusedCount: record.reusedCount,
      busy: record.busy,
      createdAt: new Date(record.createdAt).toISOString(),
      lastUsedAt: new Date(record.lastUsedAt).toISOString(),
    })),
  }));

  app.delete("/admin/sessions", async () => {
    const cleared = ctx.sessions.clear();
    return { cleared };
  });

  app.post("/admin/upstream/restart", async () => {
    await ctx.upstream.invalidate("manual restart requested");
    await ctx.upstream.stop();
    const endpoint = await ctx.upstream.resolve();
    return { url: endpoint.url, source: endpoint.source, pid: endpoint.pid ?? null };
  });
}
