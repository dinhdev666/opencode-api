/**
 * Operational endpoints. Handy for debugging a deployment without shell access.
 */
import type { FastifyInstance } from "fastify";
import type { AppContext } from "../context.js";
import { ApiError } from "../errors.js";
import { derivedBurst } from "../http/rateLimit.js";
import { sessionHashStats } from "../upstream/sessions.js";
import { SERVICE_NAME, VERSION } from "../version.js";

export function registerAdminRoutes(app: FastifyInstance, ctx: AppContext): void {
  /**
   * When the last `POST /admin/upstream/restart` ran.
   *
   * A restart kills the shared upstream and fails every in-flight turn, so the
   * route is rate-limited to `OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS` (5 s by
   * default). `0` disables the cooldown.
   */
  let lastRestartAt = 0;
  /** Last forced event-stream reconnect, for the same cooldown. */
  let lastEventReconnectAt = 0;
  /**
   * Operations currently running.
   *
   * The cooldown is recorded only after an operation succeeds (a failure must
   * not lock the operator out for the whole window). Concurrency is rejected
   * separately so two overlapping restarts cannot both kill the shared upstream.
   */
  let restartInFlight = false;
  let reconnectInFlight = false;

  const drainPayload = () => {
    const state = ctx.drain.state();
    return {
      draining: state.draining,
      since: state.since === null ? null : new Date(state.since).toISOString(),
    };
  };

  /** Reject a privileged operation that is still inside its cooldown window. */
  const assertCooldown = (lastAt: number, cooldownMs: number, subject: string): void => {
    const sinceLast = Date.now() - lastAt;
    if (cooldownMs > 0 && lastAt > 0 && sinceLast < cooldownMs) {
      const retryAfterMs = cooldownMs - sinceLast;
      throw new ApiError(
        429,
        "rate_limit_error",
        `${subject} ${Math.round(sinceLast / 1000)}s ago; retry in ${Math.ceil(retryAfterMs / 1000)}s.`,
        { code: "rate_limit_exceeded", retryAfterMs },
      );
    }
  };

  /** Reject a second invocation of an operation that is still running. */
  const assertNotInFlight = (inFlight: boolean, subject: string): void => {
    if (!inFlight) return;
    throw new ApiError(429, "rate_limit_error", `${subject} is already in progress; retry when it completes.`, {
      code: "operation_in_progress",
      retryAfterMs: 1_000,
    });
  };

  app.get("/admin/status", async () => {
    const upstream = ctx.upstream.status();
    const catalog = ctx.models.cached;
    return {
      service: SERVICE_NAME,
      version: VERSION,
      uptimeSeconds: Math.round(process.uptime()),
      draining: ctx.drain.draining,
      drainingSince: ctx.drain.since === null ? null : new Date(ctx.drain.since).toISOString(),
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
        // The age of that timestamp: `OPENCODE_MODEL_CACHE_TTL_MS` decides when a
        // retained catalogue is replaced, so the age is what tells a live list
        // from one still being served inside its retention window.
        ageMs: catalog ? Math.max(0, Date.now() - catalog.fetchedAt) : null,
      },
      sessions: {
        entries: ctx.sessions.size(),
        // The characters the one-pass prefix hashing has serialised since
        // startup: the only global performance counter in the process, and
        // otherwise reachable only from a test. Deliberately not a Prometheus
        // series — a global monotonic total has no useful label set and would
        // only add cardinality to a registry that bounds every label.
        serialisedCharacters: sessionHashStats.serialisedCharacters,
      },
      eventStream: {
        started: ctx.events.started,
        connected: ctx.events.connected,
        reconnectDelayMs: ctx.events.reconnectDelayMs,
        // A racing `stop()`+`start()` that left two loops consuming the same
        // stream is visible here as a generation that moved without the previous
        // loop having retired.
        generation: ctx.events.generation,
      },
    };
  });

  app.get("/admin/config", async () => {
    const config = ctx.config;
    // Redacted on purpose: the response is reachable by any authenticated
    // caller, so secrets (API keys, the upstream password) are never echoed.
    return {
      host: config.host,
      port: config.port,
      bodyLimitBytes: config.bodyLimitBytes,
      bodyTimeoutMs: config.bodyTimeoutMs,
      drainMs: config.drainMs,
      trustProxy: config.trustProxy,
      auth: {
        apiKeyCount: config.apiKeys.length,
        adminKeyCount: config.adminApiKeys.length,
        keyPolicyCount: Object.keys(config.keyPolicies ?? {}).length,
        usingDefaultApiKey: config.usingDefaultApiKey,
        allowNoAuth: config.allowNoAuth,
        metricsPublic: config.metricsPublic,
        // Whether a scrape token is configured, never the token itself.
        metricsTokenConfigured: config.metricsToken !== undefined,
      },
      rateLimit: {
        rpm: config.rateLimitRpm,
        // `OPENCODE_RATE_LIMIT_BURST=0` means "derive"; the route is documented
        // as the effective configuration, so it reports the capacity the limiter
        // actually enforces rather than the sentinel.
        burst: config.rateLimitBurst > 0 ? config.rateLimitBurst : derivedBurst(config.rateLimitRpm),
      },
      corsOrigins: config.corsOrigins,
      upstream: {
        url: config.upstreamUrl ?? null,
        passwordConfigured: config.upstreamPassword !== undefined,
        autostart: config.upstreamAutostart,
        binary: config.upstreamBin ?? null,
        host: config.upstreamHost,
        port: config.upstreamPort,
        extraArgs: config.upstreamExtraArgs,
        startTimeoutMs: config.upstreamStartTimeoutMs,
        requestTimeoutMs: config.upstreamRequestTimeoutMs,
        maxResponseBytes: config.maxUpstreamResponseBytes,
        firstTokenTimeoutMs: config.upstreamFirstTokenTimeoutMs,
        logMaxBytes: config.upstreamLogMaxBytes,
        restartCooldownMs: config.upstreamRestartCooldownMs,
      },
      agent: {
        name: config.agent,
        workdir: config.workdir,
        maxSteps: config.agentMaxSteps ?? null,
        permissionRuleCount: config.agentPermissions?.length ?? 0,
      },
      sessions: {
        dataDir: config.dataDir,
        cacheEnabled: config.sessionCacheEnabled,
        ttlMs: config.sessionTtlMs,
        maxEntries: config.sessionMaxEntries,
        persist: config.sessionPersist,
      },
      models: {
        cacheTtlMs: config.modelCacheTtlMs,
        aliases: Object.keys(config.modelAliases ?? {}),
        fallbacks: config.modelFallbacks ?? {},
      },
      media: {
        allowLocalFiles: config.allowLocalFiles,
        allowedFileRoots: config.allowedFileRoots,
        allowRemoteMediaUrls: config.allowRemoteMediaUrls,
        allowPrivateMediaUrls: config.allowPrivateMediaUrls,
        maxAttachmentBytes: config.maxAttachmentBytes,
        maxAttachments: config.maxAttachments,
        fetchTimeoutMs: config.mediaFetchTimeoutMs,
      },
      reasoning: {
        default: config.reasoningDefault,
        field: config.reasoningField,
        toolBridgeDenyNativeTools: config.toolBridgeDenyNativeTools,
        exposeNativeTools: config.exposeNativeTools,
        nativeToolEventName: config.nativeToolEventName,
      },
      logLevel: config.logLevel,
      metricsEnabled: config.metricsEnabled,
      instanceId: config.instanceId,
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

  // Read-only view of the per-model circuit breaker and the cached catalogue.
  // The breaker never removes the requested model from its candidate list; this
  // route makes the cooldown state visible without forcing a refresh.
  app.get("/admin/models", async () => ({
    health: ctx.models.healthSnapshot(),
    cached: ctx.models.cached ?? null,
  }));

  // Read-only event-stream diagnostics. Unlike POST /admin/events/reconnect this
  // never interrupts in-flight turns.
  app.get("/admin/events", async () => ctx.events.snapshot());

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

  // Drop one conversation's sticky session instead of every caller's. The key is
  // the `key` `GET /admin/sessions` reports (a 32-character hex digest, so it
  // needs no escaping). Idempotent and never a 404: an operator scripting this
  // should not have to first probe whether the conversation was still cached.
  app.delete<{ Params: { key: string } }>("/admin/sessions/:key", async (request) => {
    const { key } = request.params;
    // `has()` instead of `list().some(...)`: the listing flattens and sorts every
    // cached record to answer one boolean.
    const existed = ctx.sessions.has(key);
    if (existed) ctx.sessions.invalidate(key, "admin request");
    return { key, cleared: existed ? 1 : 0 };
  });

  app.post("/admin/upstream/restart", async () => {
    const cooldownMs = ctx.config.upstreamRestartCooldownMs;
    assertCooldown(lastRestartAt, cooldownMs, "The upstream was restarted");
    assertNotInFlight(restartInFlight, "An upstream restart");
    restartInFlight = true;
    try {
      await ctx.upstream.invalidate("manual restart requested");
      await ctx.upstream.stop();
      const endpoint = await ctx.upstream.resolve();
      // Only a completed restart starts the cooldown: a failed `resolve()` or
      // `stop()` leaves the operator free to retry immediately.
      lastRestartAt = Date.now();
      return { url: endpoint.url, source: endpoint.source, pid: endpoint.pid ?? null };
    } finally {
      restartInFlight = false;
    }
  });

  // Force a fresh subscription without touching the upstream process. A wedged hub
  // (a half-open socket that never rejects `read()`) was otherwise only
  // recoverable by restarting the shared upstream, which fails every in-flight
  // turn; this reuses the same stop/start pair the process-exit path uses.
  app.post("/admin/events/reconnect", async () => {
    const cooldownMs = ctx.config.upstreamRestartCooldownMs;
    assertCooldown(lastEventReconnectAt, cooldownMs, "The event stream was reconnected");
    assertNotInFlight(reconnectInFlight, "An event-stream reconnect");
    reconnectInFlight = true;
    try {
      const before = ctx.events.generation;
      await ctx.events.stop();
      ctx.events.start();
      lastEventReconnectAt = Date.now();
      return { reconnected: true, generation: ctx.events.generation, previousGeneration: before };
    } finally {
      reconnectInFlight = false;
    }
  });

  app.post("/admin/drain", async () => {
    ctx.drain.start();
    return drainPayload();
  });

  app.post("/admin/resume", async () => {
    ctx.drain.resume();
    return drainPayload();
  });

  app.get<{ Querystring: { windowMs?: string | string[] } }>("/admin/usage", async (request) => {
    const raw = request.query.windowMs;
    if (raw === undefined) return ctx.usage.snapshot();
    if (typeof raw !== "string" || !/^\d+$/.test(raw)) {
      throw ApiError.badRequest('`windowMs` must be a positive whole number of milliseconds.', {
        code: "invalid_request",
        param: "windowMs",
      });
    }
    const windowMs = Number(raw);
    if (!Number.isSafeInteger(windowMs) || windowMs <= 0) {
      throw ApiError.badRequest('`windowMs` must be a positive whole number of milliseconds.', {
        code: "invalid_request",
        param: "windowMs",
      });
    }
    return ctx.usage.snapshot({ sinceMs: ctx.usage.now() - windowMs, windowMs });
  });

  app.delete("/admin/usage", async () => {
    // Clearing the ledger is also what refills a per-key token/cost budget:
    // admission reads the same totals this route resets.
    return { reset: true, cleared: ctx.usage.reset() };
  });

  app.get<{ Querystring: { requestId?: string | string[] } }>("/admin/turns", async (request) => {
    const raw = request.query.requestId;
    if (raw !== undefined && typeof raw !== "string") {
      throw ApiError.badRequest("`requestId` must be a single string.", {
        code: "invalid_request",
        param: "requestId",
      });
    }
    return { turns: ctx.turns.list(raw === undefined ? {} : { requestId: raw }) };
  });

  app.delete("/admin/turns", async () => ({ cancelled: ctx.turns.cancelAll() }));

  app.delete<{ Params: { requestId: string } }>("/admin/turns/by-request/:requestId", async (request) => {
    const { requestId } = request.params;
    return { requestId, cancelled: ctx.turns.cancelByRequestId(requestId) };
  });

  app.delete<{ Params: { turnId: string } }>("/admin/turns/:turnId", async (request) => {
    const { turnId } = request.params;
    return { turnId, cancelled: ctx.turns.cancel(turnId) };
  });
}
