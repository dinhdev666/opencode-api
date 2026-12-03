/**
 * Operational `/admin/*` endpoints.
 *
 * Every route is driven at the HTTP layer through `buildServer(ctx)` and
 * `app.inject()`: each one requires an API key and each answers with the body
 * shape documented in `docs/API.md` §Operational endpoints. The config view is
 * also checked for redaction: it must never echo a secret back to the caller.
 */
import { describe, expect, it } from "vitest";
import type { AppContext } from "../src/context.js";
import { buildServer } from "../src/server.js";
import type { UpstreamEndpoint, UpstreamStatus } from "../src/upstream/process.js";
import { createTestContext } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/big-pickle";

/** Context whose scripted upstream reports exactly this status payload. */
function contextWithUpstreamStatus(status: UpstreamStatus): AppContext {
  const base = createTestContext();
  return {
    ...base,
    upstream: {
      ...base.upstream,
      status: () => status,
    } as unknown as AppContext["upstream"],
  };
}

/** Register one sticky session so `/admin/sessions` has a documented record. */
function seedSession(ctx: AppContext, key: string, sessionId: string): void {
  ctx.sessions.commit(key, sessionId, {
    key,
    model: MODEL,
    agent: "build",
    messages: [{ role: "user", text: "hi" }],
    toolsHash: "none",
    permissionProfile: "default",
  });
}

/** Assert an RFC 3339 timestamp the wire format documents. */
function expectIsoTimestamp(value: unknown): void {
  expect(typeof value).toBe("string");
  const text = value as string;
  expect(new Date(text).toISOString()).toBe(text);
}

describe("GET /admin/config", () => {
  it("requires an API key", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({ method: "GET", url: "/admin/config" });
    expect(response.statusCode).toBe(401);
    expect((response.json() as { error?: unknown }).error).toBeDefined();
    await app.close();
  });

  it("returns the effective configuration with every secret redacted", async () => {
    const ctx = createTestContext({
      config: {
        upstreamUrl: "http://127.0.0.1:20124",
        upstreamPassword: "super-secret-upstream-password",
        agentPermissions: [{ action: "bash", resource: "*", effect: "deny" }],
        modelAliases: { "gpt-4o": "opencode/big-pickle" },
      },
    });
    const app = await buildServer(ctx);
    const response = await app.inject({ method: "GET", url: "/admin/config", headers: AUTH });
    expect(response.statusCode).toBe(200);

    const body = response.json() as Record<string, unknown>;
    const auth = body["auth"] as Record<string, unknown>;
    // The key count and the default-key flag are reported; the keys themselves
    // are not.
    expect(auth["apiKeyCount"]).toBe(1);
    expect(auth["usingDefaultApiKey"]).toBe(false);

    const upstream = body["upstream"] as Record<string, unknown>;
    expect(upstream["url"]).toBe("http://127.0.0.1:20124");
    expect(upstream["passwordConfigured"]).toBe(true);

    const agent = body["agent"] as Record<string, unknown>;
    expect(agent["permissionRuleCount"]).toBe(1);
    const models = body["models"] as Record<string, unknown>;
    expect(models["aliases"]).toEqual(["gpt-4o"]);

    const serialised = response.body;
    expect(serialised).not.toContain("test-key");
    expect(serialised).not.toContain("super-secret-upstream-password");
    expect(serialised).not.toContain("Bearer");
    await app.close();
  });
});

describe("GET /metrics authentication", () => {
  it("requires the configured scrape token even when the endpoint is public", async () => {
    const ctx = createTestContext({
      config: { metricsEnabled: true, metricsPublic: true, metricsToken: "scrape-secret" },
    });
    const app = await buildServer(ctx);
    try {
      const missing = await app.inject({ method: "GET", url: "/metrics" });
      expect(missing.statusCode).toBe(401);

      const wrong = await app.inject({ method: "GET", url: "/metrics", headers: { "x-api-key": "not-the-token" } });
      expect(wrong.statusCode).toBe(401);

      const right = await app.inject({ method: "GET", url: "/metrics", headers: { "x-api-key": "scrape-secret" } });
      expect(right.statusCode).toBe(200);
      expect(right.headers["content-type"]).toContain("text/plain");

      // A general-purpose key is still accepted, so an operator does not need
      // to keep two credentials in the same script.
      const general = await app.inject({ method: "GET", url: "/metrics", headers: AUTH });
      expect(general.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });

  it("keeps the endpoint authenticated when no token is configured and it is not public", async () => {
    const ctx = createTestContext({ config: { metricsEnabled: true, metricsPublic: false } });
    const app = await buildServer(ctx);
    try {
      const denied = await app.inject({ method: "GET", url: "/metrics" });
      expect(denied.statusCode).toBe(401);

      const allowed = await app.inject({ method: "GET", url: "/metrics", headers: AUTH });
      expect(allowed.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });
});

describe("rate limiting", () => {
  it("limits /admin/* with its own bucket, independently of the completion routes", async () => {
    const ctx = createTestContext({ config: { rateLimitRpm: 1, rateLimitBurst: 1 } });
    const app = await buildServer(ctx);
    try {
      const first = await app.inject({ method: "GET", url: "/admin/status", headers: AUTH });
      expect(first.statusCode).toBe(200);

      // A separate bucket: completion traffic is not affected by admin traffic.
      const completion = await app.inject({
        method: "POST",
        url: "/v1/messages",
        headers: { ...AUTH, "content-type": "application/json" },
        payload: { model: "deepseek-v4.1-flash-free", max_tokens: 8, messages: [{ role: "user", content: "hi" }] },
      });
      expect(completion.statusCode).toBe(200);

      const third = await app.inject({ method: "GET", url: "/admin/status", headers: AUTH });
      expect(third.statusCode).toBe(429);
      expect(Number(third.headers["retry-after"])).toBeGreaterThanOrEqual(1);
      expect((third.json() as { error?: { type?: string } }).error?.type).toBe("rate_limit_error");
    } finally {
      await app.close();
    }
  });
});

// ------------------------------------------------------- remaining admin routes ---

const ADMIN_ROUTES: Array<{ method: "GET" | "POST" | "DELETE"; url: string }> = [
  { method: "GET", url: "/admin/status" },
  { method: "POST", url: "/admin/models/refresh" },
  { method: "GET", url: "/admin/sessions" },
  { method: "DELETE", url: "/admin/sessions" },
  { method: "POST", url: "/admin/upstream/restart" },
];

describe("admin route authentication", () => {
  it.each(ADMIN_ROUTES)("$method $url rejects a request without a key", async ({ method, url }) => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method, url });

      expect(response.statusCode).toBe(401);
      const body = response.json() as { error?: { message?: string } };
      expect(typeof body.error?.message).toBe("string");
      expect(body.error?.message ?? "").not.toBe("");
    } finally {
      await app.close();
    }
  });
});

describe("GET /admin/status", () => {
  it("returns the documented sections and the upstream stderr tail", async () => {
    const ctx = contextWithUpstreamStatus({
      ready: true,
      source: "env",
      url: "http://127.0.0.1:20124",
      pid: 4321,
      stderrTail: ["server listening on http://127.0.0.1:20124", "warn: slow provider"],
    });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "GET", url: "/admin/status", headers: AUTH });

      expect(response.statusCode).toBe(200);
      const body = response.json() as Record<string, unknown>;
      expect(typeof body["service"]).toBe("string");
      expect(typeof body["version"]).toBe("string");
      expect(typeof body["uptimeSeconds"]).toBe("number");

      const config = body["config"] as Record<string, unknown>;
      expect(config["workdir"]).toBe(ctx.config.workdir);
      expect(config["defaultAgent"]).toBe(ctx.config.agent);
      expect(config["sessionCache"]).toBe(ctx.config.sessionCacheEnabled);

      const upstream = body["upstream"] as Record<string, unknown>;
      expect(upstream["ready"]).toBe(true);
      expect(upstream["url"]).toBe("http://127.0.0.1:20124");
      expect(upstream["pid"]).toBe(4321);
      // The last stderr lines of the supervised server are exposed verbatim, so
      // an operator can diagnose a failed start without shell access.
      expect(upstream["stderrTail"]).toEqual([
        "server listening on http://127.0.0.1:20124",
        "warn: slow provider",
      ]);
      // A status without a resolved binary reports `null`, never `undefined`.
      expect(upstream["binary"]).toBeNull();

      const models = body["models"] as Record<string, unknown>;
      expect(models["cached"]).toBe(0);
      expect(models["agents"]).toBe(0);
      expect(models["fetchedAt"]).toBeNull();

      const sessions = body["sessions"] as Record<string, unknown>;
      expect(sessions["entries"]).toBe(0);
    } finally {
      await app.close();
    }
  });
});

describe("POST /admin/models/refresh", () => {
  it("reloads the catalogue and caches it for the next status call", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const before = await app.inject({ method: "GET", url: "/admin/status", headers: AUTH });
      expect((before.json() as { models: { cached: number } }).models.cached).toBe(0);

      const response = await app.inject({ method: "POST", url: "/admin/models/refresh", headers: AUTH });

      expect(response.statusCode).toBe(200);
      const body = response.json() as { refreshedAt: unknown; models: unknown; providers: unknown; agents: unknown };
      expectIsoTimestamp(body.refreshedAt);
      expect(body.models).toBe(5);
      expect(body.providers).toEqual(["opencode"]);
      expect(body.agents).toEqual(["build", "plan"]);

      const after = await app.inject({ method: "GET", url: "/admin/status", headers: AUTH });
      const status = after.json() as { models: { cached: number; agents: number; fetchedAt: unknown } };
      expect(status.models.cached).toBe(5);
      expect(status.models.agents).toBe(2);
      expectIsoTimestamp(status.models.fetchedAt);
    } finally {
      await app.close();
    }
  });
});

describe("sticky session administration", () => {
  it("lists every cached session with its documented fields", async () => {
    const ctx = createTestContext();
    seedSession(ctx, "conv-a", "ses_a");
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "GET", url: "/admin/sessions", headers: AUTH });

      expect(response.statusCode).toBe(200);
      const body = response.json() as { count: number; sessions: Array<Record<string, unknown>> };
      expect(body.count).toBe(1);
      expect(body.sessions).toHaveLength(1);

      const session = body.sessions[0] ?? {};
      expect(session["key"]).toBe("conv-a");
      expect(session["sessionId"]).toBe("ses_a");
      expect(session["model"]).toBe(MODEL);
      expect(session["agent"]).toBe("build");
      expect(session["variant"]).toBeNull();
      expect(session["deliveredCount"]).toBe(1);
      expect(session["reusedCount"]).toBe(0);
      expect(session["busy"]).toBe(false);
      expectIsoTimestamp(session["createdAt"]);
      expectIsoTimestamp(session["lastUsedAt"]);
    } finally {
      await app.close();
    }
  });

  it("drops every cached session and reports how many were cleared", async () => {
    const ctx = createTestContext();
    seedSession(ctx, "conv-a", "ses_a");
    seedSession(ctx, "conv-b", "ses_b");
    const app = await buildServer(ctx);
    try {
      const cleared = await app.inject({ method: "DELETE", url: "/admin/sessions", headers: AUTH });
      expect(cleared.statusCode).toBe(200);
      expect(cleared.json()).toEqual({ cleared: 2 });

      const after = await app.inject({ method: "GET", url: "/admin/sessions", headers: AUTH });
      expect(after.json()).toEqual({ count: 0, sessions: [] });

      const again = await app.inject({ method: "DELETE", url: "/admin/sessions", headers: AUTH });
      expect(again.json()).toEqual({ cleared: 0 });
    } finally {
      await app.close();
    }
  });
});

describe("POST /admin/upstream/restart", () => {
  it("invalidates, stops and re-resolves the upstream endpoint", async () => {
    const calls: string[] = [];
    const base = createTestContext();
    const ctx: AppContext = {
      ...base,
      upstream: {
        ...base.upstream,
        invalidate: async (reason: string): Promise<void> => {
          calls.push(`invalidate:${reason}`);
        },
        stop: async (): Promise<void> => {
          calls.push("stop");
        },
        resolve: async (): Promise<UpstreamEndpoint> => {
          calls.push("resolve");
          return { url: "http://127.0.0.1:20222", password: "rotated", source: "spawned", pid: 987 };
        },
      } as unknown as AppContext["upstream"],
    };
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "POST", url: "/admin/upstream/restart", headers: AUTH });

      expect(response.statusCode).toBe(200);
      expect(response.json()).toEqual({ url: "http://127.0.0.1:20222", source: "spawned", pid: 987 });
      // The endpoint password resolved with the new endpoint stays server-side.
      expect(response.body).not.toContain("rotated");
      // Documented order: invalidate, stop the spawned server, resolve a new one.
      expect(calls).toEqual(["invalidate:manual restart requested", "stop", "resolve"]);
    } finally {
      await app.close();
    }
  });
});