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
  /** Reason strings passed to `markStale()` / `reprobe()`, in call order. */
  stale: string[];
  reprobe: string[];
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
  const stale: string[] = [];
  const reprobe: string[] = [];
  const upstream = {
    resolve: async () => ({ url: `http://127.0.0.1:${port}`, password: undefined, source: "env" as const }),
    markStale: (reason: string) => {
      stale.push(reason);
    },
    reprobe: (reason: string) => {
      reprobe.push(reason);
    },
  } as unknown as UpstreamProcess;

  const client = new OpencodeClient(upstream, config, log, metrics, clientOptions);
  const item: FakeUpstream = {
    url: `http://127.0.0.1:${port}`,
    client,
    metrics,
    stale,
    reprobe,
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

/** A client whose resolved endpoint points at a port nothing listens on. */
async function refusingUpstream(upstreamRequestTimeoutMs: number): Promise<FakeUpstream> {
  const probe = http.createServer();
  await new Promise<void>((resolve) => probe.listen(0, "127.0.0.1", resolve));
  const { port } = probe.address() as AddressInfo;
  await new Promise<void>((resolve) => probe.close(() => resolve()));
  return stubUpstream(`http://127.0.0.1:${port}`, upstreamRequestTimeoutMs);
}

/** A server that answers every request with `401`. */
async function rejectingUpstream(): Promise<FakeUpstream> {
  const server = http.createServer((_request, response) => {
    response.writeHead(401, { "content-type": "application/json" });
    response.end('{"message":"unauthorized"}');
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  const item = stubUpstream(`http://127.0.0.1:${port}`, 5_000);
  item.close = async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  };
  open.push(item);
  return item;
}

/** A client over a scripted `UpstreamProcess` that records lifecycle calls. */
function stubUpstream(
  url: string,
  upstreamRequestTimeoutMs = 5_000,
  options: { resolveDelayMs?: number } = {},
): FakeUpstream {
  const config = testConfig({ upstreamRequestTimeoutMs });
  const stale: string[] = [];
  const reprobe: string[] = [];
  const upstream = {
    resolve: async () => {
      // A cold start (spawn + readiness) or a re-probe can take seconds; the
      // delay models a caller that disconnects while `resolve()` is still busy.
      if (options.resolveDelayMs !== undefined) await delay(options.resolveDelayMs);
      return { url, password: undefined, source: "env" as const };
    },
    markStale: (reason: string) => {
      stale.push(reason);
    },
    reprobe: (reason: string) => {
      reprobe.push(reason);
    },
  } as unknown as UpstreamProcess;
  // The client and the fixture share one registry: `metricValues()` reads this
  // instance, so a second one would observe nothing the client recorded.
  const metrics = createMetrics({ enabled: false });
  return {
    url,
    client: new OpencodeClient(upstream, config, createLogger(config), metrics),
    metrics,
    stale,
    reprobe,
    close: async () => undefined,
  };
}

/** A real HTTP listener that answers every request with the same `200` body. */
async function respondingUpstream(body: string): Promise<FakeUpstream> {
  const server = http.createServer((_request, response) => {
    response.writeHead(200, { "content-type": "application/json" });
    response.end(body);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  const item = stubUpstream(`http://127.0.0.1:${port}`, 5_000);
  item.close = async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  };
  open.push(item);
  return item;
}

/** A real HTTP listener that answers `200 {"data":{"id":"ses_1"}}` and counts requests. */
async function countingUpstream(options: { resolveDelayMs?: number } = {}): Promise<{
  item: FakeUpstream;
  requests: () => number;
}> {
  let requests = 0;
  const server = http.createServer((_request, response) => {
    requests += 1;
    response.writeHead(200, { "content-type": "application/json" });
    response.end('{"data":{"id":"ses_1"}}');
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  const item = stubUpstream(`http://127.0.0.1:${port}`, 5_000, options);
  item.close = async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  };
  open.push(item);
  return { item, requests: () => requests };
}

/**
 * A real HTTP listener that sends a response head plus a partial body and then
 * stalls, so the pending read sits inside the body window rather than before the
 * head. That is the window the timeout timer stays armed for; `hangingUpstream`
 * never sends a head and therefore cannot reach it.
 */
async function stallingUpstream(
  options: { responseTimeoutMs: number; requestTimeoutMs: number },
): Promise<FakeUpstream> {
  const server = http.createServer((_request, response) => {
    response.writeHead(200, { "content-type": "application/json" });
    // A prefix, so the client is mid-body when it hangs. Never `end()`.
    response.write('{"data":{"id":"ses_partial"');
  });
  server.setTimeout(options.responseTimeoutMs);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  const item = stubUpstream(`http://127.0.0.1:${port}`, options.requestTimeoutMs);
  item.close = async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  };
  open.push(item);
  return item;
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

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

  it("reports a timeout that fires during the body read as a 504", async () => {
    // The timeout window must cover the whole request, not just the head: the
    // timer stays armed while `response.text()` runs, and `hangingUpstream` never
    // sends a head, so this branch had no coverage at all before.
    const upstream = await stallingUpstream({ responseTimeoutMs: 60_000, requestTimeoutMs: 150 });

    await expect(upstream.client.request("/api/model", { operation: "test" })).rejects.toMatchObject({
      status: 504,
      kind: "timeout_error",
      code: "upstream_timeout",
    });

    const requests = await metricValues(upstream, "opencode_api_upstream_requests_total");
    expect(requests.map((value) => value.labels?.["outcome"])).toEqual(["timeout"]);
    // A timeout re-probes the endpoint; it must not discard the shared child.
    expect(upstream.reprobe).toHaveLength(1);
    expect(upstream.stale).toHaveLength(0);
  });

  it("keeps the gateway's own timeout when the caller aborts during the body read", async () => {
    // Both signals are set by the time the read rejects. The gateway's deadline
    // is the authoritative one: reporting "the client closed the request" while
    // the gateway itself gave up sends the caller the wrong status and hides the
    // timeout from `upstream_requests_total{outcome="timeout"}`.
    const upstream = await stallingUpstream({ responseTimeoutMs: 60_000, requestTimeoutMs: 150 });
    const controller = new AbortController();
    setTimeout(() => controller.abort(), 500);

    await expect(
      upstream.client.request("/api/model", { operation: "test", signal: controller.signal }),
    ).rejects.toMatchObject({ status: 504, code: "upstream_timeout" });

    const requests = await metricValues(upstream, "opencode_api_upstream_requests_total");
    expect(requests.map((value) => value.labels?.["outcome"])).toEqual(["timeout"]);
    expect(upstream.reprobe).toHaveLength(1);
    expect(upstream.stale).toHaveLength(0);
  });

  it("does not mark the upstream stale when the caller disconnects mid-body", async () => {
    // A caller disconnect is not an upstream failure: `markStale()` would kill
    // the child shared with every concurrent turn.
    const upstream = await stallingUpstream({ responseTimeoutMs: 60_000, requestTimeoutMs: 60_000 });
    const controller = new AbortController();
    const pending = upstream.client.request("/api/model", { operation: "test", signal: controller.signal });
    setTimeout(() => controller.abort(), 40);

    await expect(pending).rejects.toMatchObject({ status: 499, kind: "timeout_error" });

    const requests = await metricValues(upstream, "opencode_api_upstream_requests_total");
    expect(requests.map((value) => value.labels?.["outcome"])).toEqual(["aborted"]);
    expect(upstream.stale).toHaveLength(0);
    expect(upstream.reprobe).toHaveLength(0);
  });

  it("rejects a 2xx body that is empty or not a JSON object", async () => {
    for (const body of ["", "null"]) {
      const upstream = await respondingUpstream(body);
      const expected = {
        status: 503,
        kind: "overloaded_error",
        code: "upstream_invalid_json",
        upstreamStatus: 200,
      };

      // Pre-fix an empty body returned `undefined` and a literal `null` passed
      // `safeParse`, so both reached `response.data` as a bare `TypeError` —
      // outside the ApiError taxonomy, i.e. HTTP 500 for `/ready`,
      // `/v1/models` and every `ModelRegistry.resolve()`.
      await expect(upstream.client.listModels()).rejects.toMatchObject(expected);
      await expect(
        upstream.client.createSession({ model: { providerID: "opencode", id: "m" }, agent: "build" }),
      ).rejects.toMatchObject(expected);

      // Both cases are the same invalid-JSON outcome as a syntax error.
      const requests = await metricValues(upstream, "opencode_api_upstream_requests_total");
      expect(requests.map((value) => value.labels?.["outcome"])).toEqual(["invalid_json", "invalid_json"]);
    }
  });

  it("does not issue the upstream call when the caller aborts during resolve()", async () => {
    // `resolve()` (cold start + readiness) is bounded by 30 s, so it is exactly
    // where a client disconnect is most likely and was least visible.
    const { item, requests } = await countingUpstream({ resolveDelayMs: 50 });
    const controller = new AbortController();
    const creating = item.client.createSession(
      { model: { providerID: "opencode", id: "m" }, agent: "build" },
      { signal: controller.signal },
    );
    setTimeout(() => controller.abort(), 10);

    // Pre-fix the signal was only observed after `resolve()`, so the request ran
    // against a live upstream the caller had already abandoned — for `prompt()`
    // that is a real, billed turn nobody is left to read.
    await expect(creating).rejects.toMatchObject({
      status: 499,
      kind: "timeout_error",
      message: "Client closed the request.",
    });
    expect(requests()).toBe(0);

    const values = await metricValues(item, "opencode_api_upstream_requests_total");
    expect(values).toHaveLength(1);
    expect(values[0]?.value).toBe(1);
    expect(values[0]?.labels?.["operation"]).toBe("session.create");
    expect(values[0]?.labels?.["outcome"]).toBe("aborted");
  });

  it("does not issue the upstream call for a signal aborted before the call", async () => {
    const { item, requests } = await countingUpstream();
    const controller = new AbortController();
    controller.abort();

    // An already-aborted signal never emits another "abort" event, so a listener
    // attached after the fact used to miss it entirely and the call proceeded.
    await expect(
      item.client.createSession(
        { model: { providerID: "opencode", id: "m" }, agent: "build" },
        { signal: controller.signal },
      ),
    ).rejects.toMatchObject({ status: 499, kind: "timeout_error", message: "Client closed the request." });
    expect(requests()).toBe(0);

    const values = await metricValues(item, "opencode_api_upstream_requests_total");
    expect(values).toHaveLength(1);
    expect(values[0]?.labels?.["outcome"]).toBe("aborted");
  });
});

// ------------------------------------------------------------------- COR-09 ---

describe("OpencodeClient endpoint invalidation (COR-09)", () => {
  it("re-verifies instead of killing the shared server on a timeout", async () => {
    const upstream = await hangingUpstream(150, { catalogueTimeoutMs: 150 });

    await expect(upstream.client.listModels()).rejects.toMatchObject({ code: "upstream_timeout" });

    // One slow catalogue call used to SIGKILL the server shared with every
    // in-flight turn; now the child survives and the endpoint is re-probed.
    expect(upstream.reprobe).toHaveLength(1);
    expect(upstream.reprobe[0]).toContain("timed out");
    expect(upstream.stale).toHaveLength(0);
  });

  it("still replaces the process on a network error", async () => {
    const upstream = await refusingUpstream(5_000);

    await expect(upstream.client.listModels()).rejects.toMatchObject({ code: "upstream_unreachable" });

    expect(upstream.stale).toHaveLength(1);
    expect(upstream.stale[0]).toContain("failed");
    expect(upstream.reprobe).toHaveLength(0);
  });

  it("still replaces the process when the upstream rejects the credentials", async () => {
    const upstream = await rejectingUpstream();

    await expect(upstream.client.listModels()).rejects.toMatchObject({ code: "upstream_unauthorized" });

    expect(upstream.stale).toHaveLength(1);
    expect(upstream.reprobe).toHaveLength(0);
  });

  it("rejects a session envelope without a usable id", async () => {
    // `requireData()` only proved the payload was an object, so `{"data":{}}`
    // handed `undefined` to subscribe/prompt/commit and the caller saw a
    // spurious 404 or 504 instead of an upstream failure.
    const upstream = await respondingUpstream('{"data":{}}');

    await expect(upstream.client.createSession({} as never)).rejects.toMatchObject({
      status: 503,
      code: "upstream_invalid_json",
    });
    await expect(upstream.client.prompt("ses_1", "hello")).rejects.toMatchObject({
      status: 503,
      code: "upstream_invalid_json",
    });
  });

  it("drops a catalogue entry the surfaces cannot read", async () => {
    // An entry without `capabilities` used to reach `supportsInput()` and escape
    // as a bare TypeError (HTTP 500) on the first media request.
    const upstream = await respondingUpstream(
      JSON.stringify({
        data: [
          { id: "good", modelID: "good", providerID: "opencode", capabilities: { input: ["text"], output: ["text"] } },
          { id: "no-capabilities", modelID: "no-capabilities", providerID: "opencode" },
          { id: "no-output", modelID: "no-output", providerID: "opencode", capabilities: { input: ["text"] } },
          "not-an-object",
        ],
      }),
    );

    const models = await upstream.client.listModels();
    expect(models.map((model) => model.id)).toEqual(["good"]);
  });
});