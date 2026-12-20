/**
 * Operational `/admin/*` endpoints.
 *
 * Every route is driven at the HTTP layer through `buildServer(ctx)` and
 * `app.inject()`: each one requires an API key and each answers with the body
 * shape documented in `docs/API.md` §Operational endpoints. The config view is
 * also checked for redaction: it must never echo a secret back to the caller.
 *
 * The last two describes cover the credential tier (`OPENCODE_ADMIN_API_KEYS`),
 * the always-on failed-authentication limiter and the paths the request
 * limiter must never touch.
 */
import { Agent, request as httpRequest } from "node:http";
import type { AddressInfo, Socket } from "node:net";
import pino, { type DestinationStream } from "pino";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { AppContext } from "../src/context.js";
import type { Config } from "../src/config.js";
import { armBodyDeadline, clearBodyDeadline } from "../src/http/timeout.js";
import { loggerOptions } from "../src/logger.js";
import { buildServer } from "../src/server.js";
import type { UpstreamEndpoint, UpstreamStatus } from "../src/upstream/process.js";
import { createTestContext } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/big-pickle";

afterEach(() => {
  vi.useRealTimers();
});

/** A `Config.trustProxy` value narrowed to the allow-list Fastify accepts. */
function proxyList(config: Config): readonly string[] {
  const value = config.trustProxy;
  if (typeof value === "boolean" || typeof value === "number") {
    throw new Error(`expected a trusted-proxy allow-list, received ${String(value)}`);
  }
  return value;
}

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

  it("reports the derived burst when OPENCODE_RATE_LIMIT_BURST is left at 0", async () => {
    // `0` means "derive" (`derivedBurst(rpm)`), and the route is documented as
    // returning the *effective* configuration: 60 rpm derives a burst of 10.
    const ctx = createTestContext({ config: { rateLimitRpm: 60, rateLimitBurst: 0 } });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "GET", url: "/admin/config", headers: AUTH });

      expect(response.statusCode).toBe(200);
      const rateLimit = (response.json() as Record<string, unknown>)["rateLimit"] as Record<string, unknown>;
      expect(rateLimit["rpm"]).toBe(60);
      expect(rateLimit["burst"]).toBe(10);
    } finally {
      await app.close();
    }
  });

  it("keeps an explicit burst and derives the disabled limiter's floor", async () => {
    const explicit = createTestContext({ config: { rateLimitRpm: 60, rateLimitBurst: 25 } });
    const explicitApp = await buildServer(explicit);
    try {
      const response = await explicitApp.inject({ method: "GET", url: "/admin/config", headers: AUTH });
      const rateLimit = (response.json() as Record<string, unknown>)["rateLimit"] as Record<string, unknown>;
      expect(rateLimit["burst"]).toBe(25);
    } finally {
      await explicitApp.close();
    }

    // `derivedBurst(0)` floors at 1, which is the capacity the disabled limiter
    // holds; the route must report what the limiter actually enforces.
    const disabled = createTestContext({ config: { rateLimitRpm: 0, rateLimitBurst: 0 } });
    const disabledApp = await buildServer(disabled);
    try {
      const response = await disabledApp.inject({ method: "GET", url: "/admin/config", headers: AUTH });
      const rateLimit = (response.json() as Record<string, unknown>)["rateLimit"] as Record<string, unknown>;
      expect(rateLimit["burst"]).toBe(1);
    } finally {
      await disabledApp.close();
    }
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

  it("never touches the exempt paths, even with a drained bucket", async () => {
    // `docs/API.md` and the README promise that `/`, `/health`, `/ready` and
    // `/healthz` are not rate limited. Drain the credential-less bucket first
    // (burst 1, so the eleventh request is certainly over budget), then prove
    // the probes still answer.
    const ctx = createTestContext({
      config: { rateLimitRpm: 1, rateLimitBurst: 1, allowNoAuth: true, metricsEnabled: true, metricsPublic: true },
    });
    const app = await buildServer(ctx);
    try {
      for (let index = 0; index < 11; index += 1) {
        const throttled = await app.inject({
          method: "GET",
          url: "/v1/models",
          headers: { "x-forwarded-for": "198.51.100.7" },
        });
        if (index === 0) expect(throttled.statusCode).toBe(200);
        if (index === 10) expect(throttled.statusCode).toBe(429);
      }

      for (const url of ["/", "/health", "/healthz"]) {
        const response = await app.inject({ method: "GET", url });
        expect(response.statusCode, `${url} must not be rate limited`).toBe(200);
      }

      // An anonymous `/metrics` is charged to its own always-on bucket, so the
      // drained per-key bucket above does not apply to it: its own burst 10 does,
      // and the eleventh scrape is over budget (H1).
      for (let index = 0; index < 11; index += 1) {
        const metrics = await app.inject({ method: "GET", url: "/metrics" });
        if (index < 10) expect(metrics.statusCode, `scrape ${index + 1}`).toBe(200);
        else expect(metrics.statusCode).toBe(429);
      }

      // `/ready` may answer 503 when no catalogue is cached; what matters is
      // that the limiter never answers 429 for it.
      const ready = await app.inject({ method: "GET", url: "/ready" });
      expect(ready.statusCode).not.toBe(429);
      expect([200, 503]).toContain(ready.statusCode);
    } finally {
      await app.close();
    }
  });

  it("does not mint a fresh bucket from a spoofed address when only a declared proxy is trusted", async () => {
    // SEC-10 regression: `trustProxy: true` took `request.ip` straight from
    // `x-forwarded-for`, so each spoofed value produced a new bucket and the
    // limit never applied. A CIDR allow-list that does not cover the peer keeps
    // the address the socket reports.
    const spoofed = { "x-forwarded-for": "1.1.1.1" };
    const trusted = createTestContext({
      config: { allowNoAuth: true, rateLimitRpm: 1, rateLimitBurst: 1, trustProxy: ["10.0.0.0/8"] },
    });
    const trustedApp = await buildServer(trusted);
    try {
      expect(proxyList(trusted.config)).toEqual(["10.0.0.0/8"]);
      const first = await trustedApp.inject({
        method: "GET",
        url: "/v1/models",
        headers: spoofed,
        remoteAddress: "203.0.113.9",
      });
      expect(first.statusCode).toBe(200);

      const second = await trustedApp.inject({
        method: "GET",
        url: "/v1/models",
        headers: spoofed,
        remoteAddress: "203.0.113.9",
      });
      expect(second.statusCode).toBe(429);
    } finally {
      await trustedApp.close();
    }

    // The documented contrast: trusting every hop is what makes the bucket
    // caller-controlled, so the header must be ignored when it is not trusted.
    const untrusted = createTestContext({
      config: { allowNoAuth: true, rateLimitRpm: 1, rateLimitBurst: 1, trustProxy: true },
    });
    const untrustedApp = await buildServer(untrusted);
    try {
      const first = await untrustedApp.inject({
        method: "GET",
        url: "/v1/models",
        headers: { "x-forwarded-for": "1.1.1.1" },
        remoteAddress: "203.0.113.9",
      });
      const second = await untrustedApp.inject({
        method: "GET",
        url: "/v1/models",
        headers: { "x-forwarded-for": "2.2.2.2" },
        remoteAddress: "203.0.113.9",
      });
      expect(first.statusCode).toBe(200);
      expect(second.statusCode).toBe(200);
    } finally {
      await untrustedApp.close();
    }
  });
});

// ------------------------------------------------- OPENCODE_ADMIN_API_KEYS ---

describe("OPENCODE_ADMIN_API_KEYS operator tier (SEC-11)", () => {
  it("rejects a general key on every /admin/* route once admin keys are configured", async () => {
    const ctx = createTestContext({
      config: { apiKeys: ["tenant-key", "operator-key"], adminApiKeys: ["operator-key"] },
    });
    const app = await buildServer(ctx);
    try {
      const adminKey = { authorization: "Bearer operator-key" };
      const tenantKey = { authorization: "Bearer tenant-key" };

      const allowed = await app.inject({ method: "GET", url: "/admin/config", headers: adminKey });
      expect(allowed.statusCode).toBe(200);

      for (const route of ADMIN_ROUTES) {
        const denied = await app.inject({ ...route, headers: tenantKey });
        expect(denied.statusCode, `${route.method} ${route.url} must reject a tenant key`).toBe(401);
      }

      // The tier is scoped to /admin: the tenant key keeps working elsewhere.
      const completion = await app.inject({ method: "GET", url: "/v1/models", headers: tenantKey });
      expect(completion.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });

  it("keeps accepting a general key when no admin key is configured", async () => {
    const ctx = createTestContext({ config: { apiKeys: ["only-key"], adminApiKeys: [] } });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({
        method: "GET",
        url: "/admin/status",
        headers: { authorization: "Bearer only-key" },
      });
      expect(response.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });
});

// --------------------------------------- failed-authentication limiter (SEC-12) ---

describe("failed authentication is rate limited and audited", () => {
  it("answers 429 after the auth burst and never charges a valid key", async () => {
    // `OPENCODE_RATE_LIMIT_RPM=0` keeps meaning "no request limiter"; the auth
    // bucket is independent of it and floors at 60 rpm with a burst of 10.
    const ctx = createTestContext({ config: { rateLimitRpm: 0, rateLimitBurst: 0 } });
    const app = await buildServer(ctx);
    try {
      const rejections: number[] = [];
      for (let index = 0; index < 11; index += 1) {
        const response = await app.inject({
          method: "GET",
          url: "/v1/models",
          headers: { authorization: "Bearer wrong-key" },
        });
        rejections.push(response.statusCode);
      }

      expect(rejections.filter((status) => status === 401)).toHaveLength(10);
      expect(rejections[10]).toBe(429);

      const drained = await app.inject({
        method: "GET",
        url: "/v1/models",
        headers: { authorization: "Bearer wrong-key" },
      });
      expect(drained.statusCode).toBe(429);
      expect(Number(drained.headers["retry-after"])).toBeGreaterThanOrEqual(1);

      // A valid credential never spends the failed-auth budget.
      const valid = await app.inject({ method: "GET", url: "/v1/models", headers: AUTH });
      expect(valid.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });

  it("logs a rejected request at warn without the presented credential", async () => {
    const lines: string[] = [];
    const destination = {
      write: (line: string) => {
        lines.push(line);
      },
    } as unknown as DestinationStream;
    // `debug` is dropped at `warn`, so this also pins that the audit line is
    // visible at the documented default level.
    const log = pino(loggerOptions(createTestContext({ config: { logLevel: "warn" } }).config), destination);

    const ctx = createTestContext();
    const app = await buildServer({ ...ctx, log });
    try {
      const rejected = await app.inject({
        method: "GET",
        url: "/v1/models",
        headers: { authorization: "Bearer guessed-secret-value" },
      });
      expect(rejected.statusCode).toBe(401);

      const audit = lines.join("");
      expect(audit).toContain("authentication failed");
      expect(audit).toContain('"level":40');
      expect(audit).toContain('"route":"/v1/models"');
      expect(audit).not.toContain("guessed-secret-value");
      expect(audit).not.toContain("Bearer");
    } finally {
      await app.close();
    }
  });
});

// --------------------------------------------------- body receipt (SEC-14) ---

interface SlowBody {
  /** Resolves when the server closed the connection before answering. */
  readonly closed: Promise<void>;
  /** Resolves with the client socket, so the test can stop the write loop. */
  readonly socket: Promise<Socket>;
}

/**
 * Send a chunked body that never finishes.
 *
 * The body keeps growing, so the socket is never idle: an idle socket timer
 * cannot catch this, which is exactly why the body deadline is wall-clock.
 *
 * `headers` defaults to the authenticated set; `gapMs` widens the interval
 * between chunks for a test that must outlive several configured deadlines.
 */
function sendUnterminatedBody(port: number, headers: Record<string, string> = AUTH, gapMs = 10): SlowBody {
  let ready: (socket: Socket) => void = () => undefined;
  const socket = new Promise<Socket>((resolve) => {
    ready = resolve;
  });

  const closed = new Promise<void>((resolve) => {
    let settled = false;
    const finish = (): void => {
      if (settled) return;
      settled = true;
      clearInterval(ticker);
      resolve();
    };

    const request = httpRequest(
      {
        host: "127.0.0.1",
        port,
        method: "POST",
        path: "/v1/chat/completions",
        headers: { ...headers, "content-type": "application/json", "transfer-encoding": "chunked" },
      },
      (response) => {
        // A response means the body was accepted, which this test never expects.
        response.resume();
      },
    );
    request.on("error", finish);
    request.on("socket", (clientSocket) => {
      clientSocket.on("error", finish);
      clientSocket.on("close", finish);
      ready(clientSocket);
    });
    const ticker = setInterval(() => {
      request.write('10\r\n{"model":"x"}\r\n');
    }, gapMs);
  });

  return { closed, socket };
}

describe("OPENCODE_BODY_TIMEOUT_MS bounds body receipt (SEC-14)", () => {
  it("destroys the socket of a caller that never finishes its request body", async () => {
    const ctx = createTestContext({ config: { allowNoAuth: true, bodyTimeoutMs: 150 } });
    const app = await buildServer(ctx);
    await app.listen({ host: "127.0.0.1", port: 0 });
    const address = app.server.address() as AddressInfo;
    const body = sendUnterminatedBody(address.port);
    try {
      const outcome = await Promise.race([
        body.closed.then(() => "closed" as const),
        new Promise<"still-open">((resolve) => setTimeout(() => resolve("still-open"), 1500)),
      ]);
      expect(outcome).toBe("closed");
    } finally {
      (await body.socket).destroy();
      await app.close();
    }
  });

  it("also bounds a body the authenticator already rejected", async () => {
    // The 401 is sent from an `onRequest` hook, so Fastify never reaches
    // `preParsing`: a deadline armed there would never be installed and the
    // unauthenticated dribbler would hold the socket for free.
    const ctx = createTestContext({ config: { bodyTimeoutMs: 300 } });
    const app = await buildServer(ctx);
    await app.listen({ host: "127.0.0.1", port: 0 });
    const address = app.server.address() as AddressInfo;
    const body = sendUnterminatedBody(address.port, {});
    try {
      const outcome = await Promise.race([
        body.closed.then(() => "closed" as const),
        new Promise<"still-open">((resolve) => setTimeout(() => resolve("still-open"), 1500)),
      ]);
      expect(outcome).toBe("closed");
    } finally {
      (await body.socket).destroy();
      await app.close();
    }
  });

  it("leaves a keep-alive connection usable after the body was received", async () => {
    // The control for the fix above: a request whose body did arrive must disarm
    // the deadline, or a second request on the same connection — and a long
    // `stream: true` response — would be destroyed after `bodyTimeoutMs`.
    const ctx = createTestContext({ config: { bodyTimeoutMs: 200 } });
    const app = await buildServer(ctx);
    await app.listen({ host: "127.0.0.1", port: 0 });
    const address = app.server.address() as AddressInfo;

    const responses: number[] = [];
    const agent = new Agent({ keepAlive: true, maxSockets: 1 });
    const call = (): Promise<number> =>
      new Promise<number>((resolve, reject) => {
        const request = httpRequest(
          {
            host: "127.0.0.1",
            port: address.port,
            method: "POST",
            path: "/v1/models",
            agent,
            headers: { ...AUTH, "content-type": "application/json", "content-length": "2" },
          },
          (response) => {
            response.resume();
            response.on("end", () => resolve(response.statusCode ?? 0));
          },
        );
        request.on("error", reject);
        request.end("{}");
      });

    try {
      responses.push(await call());
      // Well past the configured deadline: a stale timer would have destroyed
      // the pooled socket by now.
      await new Promise((resolve) => setTimeout(resolve, 500));
      responses.push(await call());
      expect(responses).toEqual([404, 404]);
    } finally {
      agent.destroy();
      await app.close();
    }
  });
});

describe("the body deadline never outlives body receipt (SEC-14)", () => {
  it("destroys the socket once the wall-clock deadline expires mid-body", async () => {
    vi.useFakeTimers();
    const destroy = vi.fn();
    const request = {
      raw: { socket: { destroy }, complete: false },
    } as unknown as Parameters<typeof armBodyDeadline>[0];
    const reply = { raw: { once: () => undefined } } as unknown as Parameters<typeof armBodyDeadline>[1];

    // Armed and never cleared: the callback fires and destroys the socket, which
    // a wall clock does even though the socket is not idle.
    armBodyDeadline(request, reply, { bodyTimeoutMs: 20 });
    await vi.advanceTimersByTimeAsync(60);
    expect(destroy).toHaveBeenCalledTimes(1);
  });

  it("spares a socket whose body finished while the deadline was still armed", async () => {
    vi.useFakeTimers();
    // A rejected request can keep its connection: Node dumps the unread
    // remainder and reuses the socket, which may be streaming a long response
    // when the timer fires. The completeness of the body decides, at fire time.
    const destroy = vi.fn();
    const request = {
      raw: { socket: { destroy }, complete: true },
    } as unknown as Parameters<typeof armBodyDeadline>[0];
    const reply = { raw: { once: () => undefined } } as unknown as Parameters<typeof armBodyDeadline>[1];

    armBodyDeadline(request, reply, { bodyTimeoutMs: 20 });
    await vi.advanceTimersByTimeAsync(60);
    expect(destroy).not.toHaveBeenCalled();
  });

  it("is inert once cleared, which is what the preHandler hook does", async () => {
    vi.useFakeTimers();
    const destroy = vi.fn();
    const request = {
      raw: { socket: { destroy }, complete: false },
    } as unknown as Parameters<typeof armBodyDeadline>[0];
    const reply = { raw: { once: () => undefined } } as unknown as Parameters<typeof armBodyDeadline>[1];

    armBodyDeadline(request, reply, { bodyTimeoutMs: 20 });
    // The parsed body is complete by `preHandler`; the deadline must not outlive
    // that point, or a long `stream: true` response would be destroyed.
    clearBodyDeadline(request);
    await vi.advanceTimersByTimeAsync(60);
    expect(destroy).not.toHaveBeenCalled();
  });

  it("does not extend the budget when a second path arms an already-armed request", async () => {
    vi.useFakeTimers();
    // `armBodyDeadline()` runs from the first `onRequest` hook and again from
    // `frameworkErrors`. Re-arming cleared the timer and installed a fresh full
    // budget, so the second call silently extended the bound.
    const destroy = vi.fn();
    let closeListeners = 0;
    const request = {
      raw: { socket: { destroy }, complete: false },
    } as unknown as Parameters<typeof armBodyDeadline>[0];
    const reply = {
      raw: {
        once: () => {
          closeListeners += 1;
        },
      },
    } as unknown as Parameters<typeof armBodyDeadline>[1];

    armBodyDeadline(request, reply, { bodyTimeoutMs: 30 });
    // A second arm 20 ms later must not restart the 30 ms budget.
    await vi.advanceTimersByTimeAsync(20);
    armBodyDeadline(request, reply, { bodyTimeoutMs: 30 });

    await vi.advanceTimersByTimeAsync(25);
    expect(destroy).toHaveBeenCalledTimes(1);
    expect(closeListeners).toBe(1);
  });
});

// ------------------------------------------------------- remaining admin routes ---

const ADMIN_ROUTES: Array<{ method: "GET" | "POST" | "DELETE"; url: string }> = [
  { method: "GET", url: "/admin/status" },
  { method: "POST", url: "/admin/models/refresh" },
  { method: "GET", url: "/admin/sessions" },
  { method: "DELETE", url: "/admin/sessions" },
  { method: "DELETE", url: "/admin/sessions/conv-a" },
  { method: "POST", url: "/admin/upstream/restart" },
  { method: "POST", url: "/admin/events/reconnect" },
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
  it("reports the event-stream state so a wedged hub is visible", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "GET", url: "/admin/status", headers: AUTH });
      expect(response.statusCode).toBe(200);
      const body = response.json() as { eventStream: Record<string, unknown> };
      expect(body.eventStream).toEqual({
        started: false,
        connected: false,
        reconnectDelayMs: expect.any(Number),
        generation: expect.any(Number),
      });
    } finally {
      await app.close();
    }
  });

  it("forces a fresh subscription without touching the upstream process", async () => {
    // A wedged hub was otherwise only recoverable by restarting the shared
    // upstream, which fails every in-flight turn: this reuses the same
    // stop/start pair the process-exit path uses and reports the generation.
    const ctx = createTestContext();
    const app = await buildServer(ctx);

    const stop = vi.spyOn(ctx.events, "stop").mockResolvedValue(undefined);
    const start = vi.spyOn(ctx.events, "start").mockImplementation(() => undefined);
    const upstreamStop = vi.spyOn(ctx.upstream, "stop");

    try {
      const response = await app.inject({ method: "POST", url: "/admin/events/reconnect", headers: AUTH });
      expect(response.statusCode).toBe(200);
      const body = response.json() as { reconnected: boolean; generation: number };
      expect(body.reconnected).toBe(true);
      expect(typeof body.generation).toBe("number");
      expect(stop).toHaveBeenCalledTimes(1);
      expect(start).toHaveBeenCalledTimes(1);
      // The upstream process is deliberately untouched: that is what makes this
      // safe to call while other turns are in flight.
      expect(upstreamStop).not.toHaveBeenCalled();
    } finally {
      await app.close();
    }
  });

  it("enforces the cooldown on a second /admin/events/reconnect", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const stop = vi.spyOn(ctx.events, "stop").mockResolvedValue(undefined);
    const start = vi.spyOn(ctx.events, "start").mockImplementation(() => undefined);
    try {
      const first = await app.inject({ method: "POST", url: "/admin/events/reconnect", headers: AUTH });
      expect(first.statusCode).toBe(200);
      const second = await app.inject({ method: "POST", url: "/admin/events/reconnect", headers: AUTH });
      expect(second.statusCode).toBe(429);
      expect(second.headers["retry-after"]).toBeDefined();
      expect(stop).toHaveBeenCalledTimes(1);
      expect(start).toHaveBeenCalledTimes(1);
    } finally {
      await app.close();
    }
  });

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

  it("drops one conversation's session and leaves every other caller's alone", async () => {
    const ctx = createTestContext();
    seedSession(ctx, "conv-a", "ses_a");
    seedSession(ctx, "conv-b", "ses_b");
    const app = await buildServer(ctx);
    try {
      const dropped = await app.inject({
        method: "DELETE",
        url: "/admin/sessions/conv-a",
        headers: AUTH,
      });
      expect(dropped.statusCode).toBe(200);
      expect(dropped.json()).toEqual({ key: "conv-a", cleared: 1 });

      // The other conversation is untouched: a per-conversation invalidation must
      // not become a cache flush for every caller.
      const after = await app.inject({ method: "GET", url: "/admin/sessions", headers: AUTH });
      const body = after.json() as { count: number; sessions: Array<{ key: string }> };
      expect(body.count).toBe(1);
      expect(body.sessions.map((session) => session.key)).toEqual(["conv-b"]);
    } finally {
      await app.close();
    }
  });

  it("drops one record without materialising the whole cache", async () => {
    // The route only needs a boolean. `list()` flattens and sorts every cached
    // record (up to `OPENCODE_SESSION_MAX`), so the route must not call it.
    const ctx = createTestContext();
    for (let index = 0; index < 50; index += 1) seedSession(ctx, `conv-${index}`, `ses_${index}`);
    const list = vi.spyOn(ctx.sessions, "list");
    const app = await buildServer(ctx);
    try {
      const dropped = await app.inject({ method: "DELETE", url: "/admin/sessions/conv-7", headers: AUTH });
      expect(dropped.json()).toEqual({ key: "conv-7", cleared: 1 });
      expect(list).not.toHaveBeenCalled();

      const missing = await app.inject({ method: "DELETE", url: "/admin/sessions/never-seen", headers: AUTH });
      expect(missing.json()).toEqual({ key: "never-seen", cleared: 0 });
      expect(list).not.toHaveBeenCalled();
    } finally {
      await app.close();
    }
  });

  it("answers an unknown session key idempotently instead of 404", async () => {
    const ctx = createTestContext();
    seedSession(ctx, "conv-a", "ses_a");
    const app = await buildServer(ctx);
    try {
      // An operator script must not have to probe first: clearing something that
      // is already gone is a success with nothing to report.
      const missing = await app.inject({
        method: "DELETE",
        url: "/admin/sessions/never-seen",
        headers: AUTH,
      });
      expect(missing.statusCode).toBe(200);
      expect(missing.json()).toEqual({ key: "never-seen", cleared: 0 });

      const twice = await app.inject({
        method: "DELETE",
        url: "/admin/sessions/conv-a",
        headers: AUTH,
      });
      expect(twice.json()).toEqual({ key: "conv-a", cleared: 1 });
      const third = await app.inject({
        method: "DELETE",
        url: "/admin/sessions/conv-a",
        headers: AUTH,
      });
      expect(third.json()).toEqual({ key: "conv-a", cleared: 0 });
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

  it("answers 429 inside the restart cooldown window", async () => {
    const calls: string[] = [];
    const base = createTestContext();
    const ctx: AppContext = {
      ...base,
      config: { ...base.config, upstreamRestartCooldownMs: 60_000 },
      upstream: {
        ...base.upstream,
        invalidate: async (): Promise<void> => {
          calls.push("invalidate");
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
      const first = await app.inject({ method: "POST", url: "/admin/upstream/restart", headers: AUTH });
      expect(first.statusCode).toBe(200);

      // A restart kills the shared upstream and fails every in-flight turn; with
      // the default rate limiter off, any key could otherwise cycle it freely.
      const second = await app.inject({ method: "POST", url: "/admin/upstream/restart", headers: AUTH });
      expect(second.statusCode).toBe(429);
      expect((second.json() as { error: { code: string } }).error.code).toBe("rate_limit_exceeded");
      expect(second.headers["retry-after"]).toBeDefined();
      // The throttled call never touched the upstream.
      expect(calls).toEqual(["invalidate", "stop", "resolve"]);
    } finally {
      await app.close();
    }
  });
});
