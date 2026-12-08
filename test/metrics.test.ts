/**
 * HTTP-level tests for the Prometheus scrape endpoint (`GET /metrics`).
 *
 * The endpoint is authenticated like every other route. `OPENCODE_METRICS_PUBLIC`
 * turns the key requirement off, and a configured `OPENCODE_METRICS_TOKEN` turns
 * it back on for scrapers that must not hold a general API key (see `src/auth.ts`
 * and the operational-endpoint table in `docs/API.md`).
 */
import { describe, expect, it } from "vitest";
import { buildServer } from "../src/server.js";
import { createTestContext } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const SCRAPE_TOKEN = "scrape-secret";
/** Prefix of every series the endpoint exposes. */
const SERIES_PREFIX = "opencode_api_";

interface ErrorBody {
  error: { code?: string; type?: string };
}

describe("GET /metrics when metrics are disabled", () => {
  it("answers 404 metrics_disabled for an authenticated caller", async () => {
    const ctx = createTestContext({ config: { metricsEnabled: false } });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "GET", url: "/metrics", headers: AUTH });

      expect(response.statusCode).toBe(404);
      const body = response.json() as ErrorBody;
      expect(body.error.code).toBe("metrics_disabled");
    } finally {
      await app.close();
    }
  });

  it("still requires authentication before reporting the endpoint disabled", async () => {
    const ctx = createTestContext({ config: { metricsEnabled: false } });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "GET", url: "/metrics" });

      // Authentication is checked for every non-public path before routing, so a
      // disabled endpoint is not an unauthenticated liveness signal.
      expect(response.statusCode).toBe(401);
    } finally {
      await app.close();
    }
  });
});

describe("GET /metrics authentication", () => {
  it("rejects an anonymous scrape when the endpoint is not public", async () => {
    const ctx = createTestContext({ config: { metricsEnabled: true, metricsPublic: false } });
    const app = await buildServer(ctx);
    try {
      const denied = await app.inject({ method: "GET", url: "/metrics" });
      expect(denied.statusCode).toBe(401);
      expect((denied.json() as ErrorBody).error.type).toBeDefined();

      const allowed = await app.inject({ method: "GET", url: "/metrics", headers: AUTH });
      expect(allowed.statusCode).toBe(200);
      expect(allowed.headers["content-type"]).toContain("text/plain");
      expect(allowed.body).toContain(SERIES_PREFIX);
      expect(allowed.body).toContain(`${SERIES_PREFIX}http_requests_total`);
    } finally {
      await app.close();
    }
  });

  it("serves an anonymous scrape when OPENCODE_METRICS_PUBLIC is set and no token is configured", async () => {
    const ctx = createTestContext({ config: { metricsEnabled: true, metricsPublic: true } });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "GET", url: "/metrics" });

      expect(response.statusCode).toBe(200);
      expect(response.headers["content-type"]).toContain("text/plain");
      // Prometheus text exposition of the documented `opencode_api_*` series.
      expect(response.body).toContain(SERIES_PREFIX);
    } finally {
      await app.close();
    }
  });

  it("requires the configured scrape token, then still accepts a general API key", async () => {
    const ctx = createTestContext({
      config: { metricsEnabled: true, metricsPublic: true, metricsToken: SCRAPE_TOKEN },
    });
    const app = await buildServer(ctx);
    try {
      const missing = await app.inject({ method: "GET", url: "/metrics" });
      expect(missing.statusCode).toBe(401);

      const wrong = await app.inject({ method: "GET", url: "/metrics", headers: { "x-api-key": "not-the-token" } });
      expect(wrong.statusCode).toBe(401);

      const token = await app.inject({ method: "GET", url: "/metrics", headers: { "x-api-key": SCRAPE_TOKEN } });
      expect(token.statusCode).toBe(200);
      expect(token.body).toContain(SERIES_PREFIX);

      // A configured token makes the endpoint authenticated again even though
      // `metricsPublic` is set, but a general key is still accepted so a script
      // does not need two credentials.
      const general = await app.inject({ method: "GET", url: "/metrics", headers: AUTH });
      expect(general.statusCode).toBe(200);
      expect(general.body).toContain(SERIES_PREFIX);
    } finally {
      await app.close();
    }
  });
});

describe("cost accounting (P-22)", () => {
  it("exposes the per-turn cost counter by model", async () => {
    const ctx = createTestContext({ config: { metricsEnabled: true, metricsPublic: true } });
    // The orchestrator increments this where `session.step.ended.cost` is
    // accumulated; the scrape must expose the series with its `model` label.
    ctx.metrics.cost.inc({ model: "opencode/deepseek-v4.1-flash-free" }, 0.25);
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "GET", url: "/metrics" });

      expect(response.statusCode).toBe(200);
      expect(response.body).toContain(`${SERIES_PREFIX}cost_total`);
      expect(response.body).toContain(
        `${SERIES_PREFIX}cost_total{model="opencode/deepseek-v4.1-flash-free"} 0.25`,
      );
    } finally {
      await app.close();
    }
  });
});