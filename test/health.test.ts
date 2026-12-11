/**
 * Health and readiness probes, plus the HTTP latency buckets operators read
 * alongside them.
 *
 * `/ready` is public, so it must answer from cached state only: an anonymous
 * probe may not trigger an upstream catalogue call (or a spawn attempt).
 */
import { describe, expect, it, vi } from "vitest";
import { createMetrics } from "../src/metrics/registry.js";
import { isStreamingBody, requestTimeoutFor } from "../src/http/timeout.js";
import type { UpstreamStatus } from "../src/upstream/process.js";
import { buildServer } from "../src/server.js";
import { createTestContext, defaultModels } from "./helpers/context.js";

describe("health routes", () => {
  it("answers /ready from cached state without calling the upstream", async () => {
    const ctx = createTestContext();
    const listModels = vi.spyOn(ctx.client, "listModels");
    const app = await buildServer(ctx);

    try {
      const first = await app.inject({ method: "GET", url: "/ready" });
      const second = await app.inject({ method: "GET", url: "/ready" });

      expect(listModels).not.toHaveBeenCalled();
      expect(first.statusCode).toBe(503);
      expect(second.statusCode).toBe(503);
      expect(first.json()).toMatchObject({ status: "unavailable", upstream: { ready: false } });
    } finally {
      await app.close();
    }
  });

  it("reports ready once the catalogue is cached", async () => {
    const ctx = createTestContext();
    await ctx.models.catalog();
    const app = await buildServer(ctx);

    try {
      const response = await app.inject({ method: "GET", url: "/ready" });
      expect(response.statusCode).toBe(200);
      expect(response.json()).toMatchObject({
        status: "ready",
        upstream: { ready: true, models: defaultModels().length },
      });
    } finally {
      await app.close();
    }
  });

  it("returns 503 when the upstream endpoint is not ready", async () => {
    const ctx = createTestContext();
    await ctx.models.catalog();
    (ctx.upstream as unknown as { status: () => UpstreamStatus }).status = () => ({ ready: false });
    const app = await buildServer(ctx);

    try {
      const response = await app.inject({ method: "GET", url: "/ready" });
      expect(response.statusCode).toBe(503);
      expect(response.json()).toMatchObject({ status: "unavailable", upstream: { ready: false } });
    } finally {
      await app.close();
    }
  });

  it("returns 503 while a started event stream is disconnected", async () => {
    // Every completion needs the global event stream, so a gateway that answers
    // /ready with a dead hub sends traffic into a 5 s wait and
    // `event_stream_unavailable`. The hub is started here (as `src/index.ts`
    // does) but never connects to the scripted upstream.
    const ctx = createTestContext();
    await ctx.models.catalog();
    ctx.events.start();
    const app = await buildServer(ctx);

    try {
      const response = await app.inject({ method: "GET", url: "/ready" });
      expect(response.statusCode).toBe(503);
      expect(response.json()).toMatchObject({
        status: "unavailable",
        upstream: { ready: false, event_stream: false, error: "upstream event stream is not connected" },
      });

      // Liveness is unaffected: /health only reports the endpoint.
      const health = await app.inject({ method: "GET", url: "/health" });
      expect(health.statusCode).toBe(200);
    } finally {
      await ctx.events.stop();
      await app.close();
    }
  });

  it("keeps /health and /healthz cheap and public", async () => {
    const ctx = createTestContext();
    const listModels = vi.spyOn(ctx.client, "listModels");
    const app = await buildServer(ctx);

    try {
      const health = await app.inject({ method: "GET", url: "/health" });
      const healthz = await app.inject({ method: "GET", url: "/healthz" });

      expect(health.statusCode).toBe(200);
      expect(health.json()).toMatchObject({ status: "ok", upstream: { ready: true } });
      expect(healthz.statusCode).toBe(200);
      // The alias shares one payload builder, so a service/version change cannot
      // reach one route and miss the other.
      expect(healthz.json()).toMatchObject({
        status: health.json().status,
        service: health.json().service,
        version: health.json().version,
      });
      expect(listModels).not.toHaveBeenCalled();
    } finally {
      await app.close();
    }
  });

  it("reports how old the cached catalogue is", async () => {
    // `/ready` and `/admin/status` reported the model count but not the age of the
    // cached answer, so an operator could not tell a live catalogue from one still
    // being served inside its `OPENCODE_MODEL_CACHE_TTL_MS` window.
    const ctx = createTestContext();
    const app = await buildServer(ctx);

    try {
      await ctx.models.catalog();

      const ready = await app.inject({ method: "GET", url: "/ready" });
      expect(ready.statusCode).toBe(200);
      const body = ready.json() as { upstream: { models_age_ms: number | null } };
      expect(body.upstream.models_age_ms).toBeTypeOf("number");
      expect(body.upstream.models_age_ms).toBeGreaterThanOrEqual(0);

      const status = await app.inject({
        method: "GET",
        url: "/admin/status",
        headers: { authorization: "Bearer test-key" },
      });
      expect(status.statusCode).toBe(200);
      const admin = status.json() as { models: { ageMs: number | null } };
      expect(admin.models.ageMs).toBeTypeOf("number");
      expect(admin.models.ageMs).toBeGreaterThanOrEqual(0);
    } finally {
      await app.close();
    }
  });
});

describe("per-request timeout (A2)", () => {
  it("keeps streamed responses unbounded and bounds buffered ones", () => {
    const config = { upstreamRequestTimeoutMs: 600_000 };
    expect(isStreamingBody({ stream: true })).toBe(true);
    expect(isStreamingBody({ stream: false })).toBe(false);
    expect(isStreamingBody(undefined)).toBe(false);
    expect(isStreamingBody("text")).toBe(false);

    // SSE must never be cut off; a buffered completion gets the upstream budget.
    expect(requestTimeoutFor(config, { stream: true })).toBe(0);
    expect(requestTimeoutFor(config, { stream: false })).toBe(600_000);
    expect(requestTimeoutFor(config, undefined)).toBe(600_000);
  });
});

describe("HTTP latency histogram", () => {
  it("can describe completions longer than two minutes", async () => {
    const metrics = createMetrics({ enabled: false });
    const labels = { method: "POST", route: "/v1/chat/completions", status: "200" };
    metrics.httpDuration.observe(labels, 200);
    metrics.httpDuration.observe(labels, 500);

    const exported = await metrics.registry.getMetricsAsJSON();
    const histogram = exported.find((entry) => entry.name === "opencode_api_http_request_duration_seconds");
    expect(histogram).toBeDefined();
    const values = histogram?.values ?? [];
    const bucket = (le: string): number | undefined =>
      values.find((value) => String(value.labels["le"]) === le)?.value;

    // A 200 s completion lands under le="300" (previously +Inf); 500 s gets le="600".
    expect(bucket("300")).toBe(1);
    expect(bucket("600")).toBe(2);
    expect(bucket("+Inf")).toBe(2);
  });
});