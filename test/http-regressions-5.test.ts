/**
 * Regression tests for the accepted HTTP findings H1 and H4.
 *
 * Every test drives the real Fastify app through `buildServer(ctx)` and
 * `app.inject()`; no socket is ever bound. H1 pins the malformed-request-target
 * path, which Fastify resolves in the router before any `onRequest` hook runs, so
 * the response must carry the same headers, error envelope and metric series as
 * every other rejection. H4 pins the per-credential rate-limit bucket identity:
 * a dedicated `OPENCODE_ADMIN_API_KEYS` credential must not share the `ip:`
 * bucket with a sibling key.
 */
import { describe, expect, it } from "vitest";
import type { Metrics } from "../src/metrics/registry.js";
import { buildServer } from "../src/server.js";
import { createTestContext } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };

/** One metric series out of `registry.getMetricsAsJSON()`. */
interface MetricSeries {
  labels: Record<string, string>;
  value: number;
}

/** Read every series of one counter/gauge, without assuming its metric type. */
async function metricSeries(metrics: Metrics, name: string): Promise<MetricSeries[]> {
  const json = (await metrics.registry.getMetricsAsJSON()) as unknown as Array<{
    name: string;
    values?: Array<{ labels?: Record<string, string>; value: number }>;
  }>;
  const entry = json.find((item) => item.name === name);
  return (entry?.values ?? []).map((value) => ({ labels: value.labels ?? {}, value: value.value }));
}

/** True when every expected label is present with the expected value. */
function matches(labels: Record<string, string>, expected: Record<string, string>): boolean {
  return Object.entries(expected).every(([key, value]) => labels[key] === value);
}

// ---------------------------------------------------------------------- H1 ---

describe("H1 a malformed request target goes through the gateway pipeline", () => {
  it("answers the gateway envelope with a request id, CORS headers and a metric series", async () => {
    const ctx = createTestContext({ config: { metricsEnabled: true, corsOrigins: ["*"] } });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({
        method: "GET",
        url: "/v1/models/%FF",
        headers: { origin: "https://app.example" },
      });

      expect(response.statusCode).toBe(400);
      // The existing `onRequest` hooks never run for a bad URL, so the renderer
      // itself has to set the correlation id.
      expect(typeof response.headers["x-request-id"]).toBe("string");
      expect(String(response.headers["x-request-id"]).length).toBeGreaterThan(0);
      expect(response.headers["access-control-allow-origin"]).toBe("*");

      // The Fastify raw envelope is `{"error":"Bad Request","code":...}`: the
      // gateway contract is an object `error` with message/type/code.
      const body = response.json() as { error?: { message?: unknown; type?: unknown; code?: unknown } };
      expect(typeof body.error).toBe("object");
      expect(body.error).not.toBeNull();
      expect(typeof body.error?.message).toBe("string");
      expect(typeof body.error?.type).toBe("string");
      expect(typeof body.error?.code).toBe("string");
      // The framework code stays branchable; the framework message (which quotes
      // the raw target) does not become part of the error contract.
      expect(body.error?.code).toBe("FST_ERR_BAD_URL");
      expect(body.error?.message).toBe("The request could not be processed.");

      const series = await metricSeries(ctx.metrics, "opencode_api_http_requests_total");
      expect(
        series.some((entry) => matches(entry.labels, { method: "GET", route: "unmatched", status: "400" })),
        `no http_requests_total series for the bad URL: ${JSON.stringify(series)}`,
      ).toBe(true);
    } finally {
      await app.close();
    }
  });

  it("keeps the Anthropic envelope on /v1/messages and the framework code on the OpenAI one", async () => {
    const ctx = createTestContext({ config: { metricsEnabled: true, corsOrigins: ["*"] } });
    const app = await buildServer(ctx);
    try {
      const anthropic = await app.inject({
        method: "POST",
        url: "/v1/messages/%FF",
        headers: { origin: "https://app.example" },
      });

      expect(anthropic.statusCode).toBe(400);
      const body = anthropic.json() as { type?: unknown; error?: { type?: unknown; message?: unknown; code?: unknown } };
      expect(body.type).toBe("error");
      expect(body.error?.type).toBe("invalid_request_error");
      expect(body.error?.message).toBe("The request could not be processed.");
      // The Anthropic envelope has no `code` member: this is not the OpenAI one.
      expect(body.error?.code).toBeUndefined();

      const openai = await app.inject({ method: "GET", url: "/v1/models/%FF" });
      expect(openai.statusCode).toBe(400);
      const openaiBody = openai.json() as { error?: { code?: unknown } };
      expect(openaiBody.error?.code).toBe("FST_ERR_BAD_URL");
    } finally {
      await app.close();
    }
  });
});

// ---------------------------------------------------------------------- H4 ---

describe("H4 a dedicated credential gets its own rate-limit bucket", () => {
  it("gives two admin keys separate buckets and still limits the general key", async () => {
    const ctx = createTestContext({
      config: {
        apiKeys: ["general-key"],
        adminApiKeys: ["admin-key-a", "admin-key-b"],
        rateLimitRpm: 600,
        rateLimitBurst: 1,
      },
    });
    const app = await buildServer(ctx);
    try {
      const adminCall = (key: string) =>
        app.inject({
          method: "GET",
          url: "/admin/status",
          headers: { authorization: `Bearer ${key}` },
          remoteAddress: "203.0.113.1",
        });

      // A dedicated admin key used to fall back to the shared `ip:` bucket: the
      // second operator behind the same NAT was answered `429`.
      expect((await adminCall("admin-key-a")).statusCode).toBe(200);
      expect((await adminCall("admin-key-b")).statusCode).toBe(200);

      // The same key from the same address still shares its own single bucket.
      const repeated = await adminCall("admin-key-a");
      expect(repeated.statusCode).toBe(429);
      expect((repeated.json() as { error: { type: string } }).error.type).toBe("rate_limit_error");

      const generalCall = () =>
        app.inject({
          method: "GET",
          url: "/v1/models",
          headers: { authorization: "Bearer general-key" },
          remoteAddress: "203.0.113.1",
        });

      // The general key keeps the documented per-key bucket on the api scope.
      expect((await generalCall()).statusCode).toBe(200);
      expect((await generalCall()).statusCode).toBe(429);
    } finally {
      await app.close();
    }
  });

  it("keeps the documented authentication transport for the admin tier", async () => {
    const ctx = createTestContext({
      config: { apiKeys: ["general-key"], adminApiKeys: ["admin-key-a"], rateLimitRpm: 0 },
    });
    const app = await buildServer(ctx);
    try {
      const general = await app.inject({
        method: "GET",
        url: "/admin/status",
        headers: AUTH,
        remoteAddress: "203.0.113.2",
      });
      // A general key is not an admin credential once the tier is configured.
      expect(general.statusCode).toBe(401);

      const admin = await app.inject({
        method: "GET",
        url: "/admin/status",
        headers: { authorization: "Bearer admin-key-a" },
        remoteAddress: "203.0.113.2",
      });
      expect(admin.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });
});
