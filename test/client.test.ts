/**
 * Upstream HTTP client behaviour against a server that does not answer.
 *
 * The fake upstream is a real HTTP listener, so the fetch abort, the timeout
 * timer and the metric labels all run for real.
 */
import http from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { createLogger } from "../src/logger.js";
import { createMetrics, type Metrics } from "../src/metrics/registry.js";
import { OpencodeClient } from "../src/upstream/client.js";
import type { UpstreamProcess } from "../src/upstream/process.js";
import { testConfig } from "./helpers/context.js";

interface FakeUpstream {
  url: string;
  client: OpencodeClient;
  metrics: Metrics;
  close: () => Promise<void>;
}

const open: FakeUpstream[] = [];

/** Start a server that accepts the request and never answers. */
async function hangingUpstream(
  upstreamRequestTimeoutMs: number,
  clientOptions: { catalogueTimeoutMs?: number } = {},
): Promise<FakeUpstream> {
  const server = http.createServer(() => {
    /* deliberately never respond */
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;

  const config = testConfig({ upstreamRequestTimeoutMs });
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });
  const upstream = {
    resolve: async () => ({ url: `http://127.0.0.1:${port}`, password: undefined, source: "env" as const }),
    markStale: () => undefined,
  } as unknown as UpstreamProcess;

  const client = new OpencodeClient(upstream, config, log, metrics, clientOptions);
  const item: FakeUpstream = {
    url: `http://127.0.0.1:${port}`,
    client,
    metrics,
    close: async () => {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
  open.push(item);
  return item;
}

interface MetricValueEntry {
  metricName?: string;
  labels?: Record<string, string>;
  value: number;
}

interface MetricEntry {
  name: string;
  type: string;
  values?: MetricValueEntry[];
}

/** Read one metric out of `registry.getMetricsAsJSON()` without assuming its type. */
async function metricValues(upstream: FakeUpstream, name: string): Promise<MetricValueEntry[]> {
  const json = (await upstream.metrics.registry.getMetricsAsJSON()) as unknown as MetricEntry[];
  return json.find((entry) => entry.name === name)?.values ?? [];
}

afterEach(async () => {
  while (open.length > 0) {
    const item = open.pop();
    if (item) await item.close();
  }
});

describe("OpencodeClient", () => {
  it("reports its own request timeout as a 504", async () => {
    const upstream = await hangingUpstream(150, { catalogueTimeoutMs: 150 });

    await expect(upstream.client.listModels()).rejects.toMatchObject({
      status: 504,
      kind: "timeout_error",
      code: "upstream_timeout",
    });
  });

  it("records upstream latency for a request that timed out", async () => {
    const upstream = await hangingUpstream(150, { catalogueTimeoutMs: 150 });

    await expect(upstream.client.listModels()).rejects.toMatchObject({ code: "upstream_timeout" });

    // The histogram used to be observed only after `fetch()` resolved, so exactly
    // the slow cases (timeouts, 5xx, network errors) were missing from it.
    const duration = await metricValues(upstream, "opencode_api_upstream_request_duration_seconds");
    const count = duration.find((value) => value.metricName === "opencode_api_upstream_request_duration_seconds_count");
    const sum = duration.find((value) => value.metricName === "opencode_api_upstream_request_duration_seconds_sum");
    expect(count?.value).toBe(1);
    expect(sum?.value).toBeGreaterThan(0);

    const requests = await metricValues(upstream, "opencode_api_upstream_requests_total");
    expect(requests).toHaveLength(1);
    expect(requests[0]?.value).toBe(1);
    expect(requests[0]?.labels?.["outcome"]).toBe("timeout");
  });

  it("gives catalogue requests a short timeout instead of the turn budget", async () => {
    const upstream = await hangingUpstream(60_000, { catalogueTimeoutMs: 300 });

    // The 60 s configured request timeout must not apply to any catalogue call.
    const calls: Array<() => Promise<unknown>> = [
      () => upstream.client.listModels(),
      () => upstream.client.listProviders(),
      () => upstream.client.listAgents(),
    ];
    for (const call of calls) {
      const started = Date.now();
      await expect(call()).rejects.toMatchObject({ code: "upstream_timeout" });
      expect(Date.now() - started).toBeLessThan(5_000);
    }
  });

  it("still reports a caller abort as 499", async () => {
    const upstream = await hangingUpstream(10_000);
    const controller = new AbortController();
    const pending = upstream.client.request("/api/model", {
      operation: "test",
      signal: controller.signal,
    });
    setTimeout(() => controller.abort(), 50);

    await expect(pending).rejects.toMatchObject({ status: 499 });

    // An aborted request is a slow path too, so its latency must be observed.
    const duration = await metricValues(upstream, "opencode_api_upstream_request_duration_seconds");
    const count = duration.find(
      (value) => value.metricName === "opencode_api_upstream_request_duration_seconds_count",
    );
    expect(count?.value).toBe(1);
  });

  it("cancels createSession and prompt when the caller aborts", async () => {
    const upstream = await hangingUpstream(60_000);

    const createAbort = new AbortController();
    const creating = upstream.client.createSession(
      { model: { providerID: "opencode", id: "m" }, agent: "build" },
      { signal: createAbort.signal },
    );
    setTimeout(() => createAbort.abort(), 30);
    // The caller's signal must reach the fetch, not just the queue wait: without
    // it a client disconnect stayed invisible for the whole request budget.
    await expect(creating).rejects.toMatchObject({ status: 499 });

    const promptAbort = new AbortController();
    const prompting = upstream.client.prompt("ses_1", "hello", [], { signal: promptAbort.signal });
    setTimeout(() => promptAbort.abort(), 30);
    await expect(prompting).rejects.toMatchObject({ status: 499 });

    const requests = await metricValues(upstream, "opencode_api_upstream_requests_total");
    expect(requests.map((value) => value.labels?.["outcome"])).toEqual(["aborted", "aborted"]);
    expect(requests.map((value) => value.labels?.["operation"])).toEqual(["session.create", "session.prompt"]);
  });
});