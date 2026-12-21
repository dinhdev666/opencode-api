/**
 * Regression tests for the eleventh audit pass, upstream layer.
 *
 * Every test drives the real modules through their documented seams: a loopback
 * HTTP listener, the injectable `UpstreamProcess` options, the real
 * `EventHub` parser and the real `ModelRegistry`. No live OpenCode server is
 * needed.
 */
import http from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { ApiError } from "../src/errors.js";
import { createLogger } from "../src/logger.js";
import { createMetrics } from "../src/metrics/registry.js";
import type { OpencodeAgentInfo, OpencodeModelInfo, OpencodeProviderInfo } from "../src/types/opencode.js";
import { OpencodeClient } from "../src/upstream/client.js";
import { ModelRegistry } from "../src/upstream/models.js";
import type { UpstreamProcess } from "../src/upstream/process.js";
import { defaultModels, testConfig } from "./helpers/context.js";

interface FakeUpstream {
  client: OpencodeClient;
  /** `(reason, generation)` pairs passed to `markStale()`. */
  stale: Array<[string, number | undefined]>;
  /** `(reason, generation)` pairs passed to `reprobe()`. */
  reprobe: Array<[string, number | undefined]>;
}

const servers: Array<http.Server> = [];

afterEach(async () => {
  while (servers.length > 0) {
    const server = servers.pop();
    if (!server) continue;
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

const tick = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 10));

/** Start one loopback listener and return its base URL. */
async function serve(handler: http.RequestListener): Promise<string> {
  const server = http.createServer(handler);
  servers.push(server);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  return `http://127.0.0.1:${port}`;
}

/**
 * A client over a scripted `UpstreamProcess`.
 *
 * `resolve` returns the endpoint the test currently wants, so a request that
 * started against generation 1 can be observed after the process published
 * generation 2.
 */
function clientFor(url: string): FakeUpstream {
  const stale: Array<[string, number | undefined]> = [];
  const reprobe: Array<[string, number | undefined]> = [];
  const upstream = {
    resolve: async () => ({ url, password: undefined, source: "env" as const, generation: 1 }),
    markStale: (reason: string, generation?: number) => {
      stale.push([reason, generation]);
    },
    reprobe: (reason: string, generation?: number) => {
      reprobe.push([reason, generation]);
    },
  } as unknown as UpstreamProcess;
  const config = testConfig({ upstreamRequestTimeoutMs: 5_000 });
  const client = new OpencodeClient(upstream, config, createLogger(config), createMetrics({ enabled: false }));
  return { client, stale, reprobe };
}

// ------------------------------------------------------------------ B-04 ---

describe("B-04 endpoint generations reach the lifecycle calls", () => {
  it("names the failing endpoint generation when a request times out", async () => {
    const url = await serve((_request, _response) => {
      /* never answers: the client must time out */
    });
    const stale: Array<[string, number | undefined]> = [];
    const reprobe: Array<[string, number | undefined]> = [];
    const config = testConfig({ upstreamRequestTimeoutMs: 40 });
    const upstream = {
      resolve: async () => ({ url, password: undefined, source: "env" as const, generation: 7 }),
      markStale: (reason: string, generation?: number) => stale.push([reason, generation]),
      reprobe: (reason: string, generation?: number) => reprobe.push([reason, generation]),
    } as unknown as UpstreamProcess;
    const client = new OpencodeClient(upstream, config, createLogger(config), createMetrics({ enabled: false }));

    await expect(client.getSession("ses_1")).rejects.toMatchObject({ code: "upstream_timeout" });
    expect(reprobe).toHaveLength(1);
    expect(reprobe[0]?.[1]).toBe(7);
    expect(stale).toHaveLength(0);
  });

  it("names the failing endpoint generation when the transport fails", async () => {
    // A port that was bound and released refuses the connection.
    const server = http.createServer();
    servers.push(server);
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as AddressInfo;
    await new Promise<void>((resolve) => server.close(() => resolve()));
    servers.pop();

    const stale: Array<[string, number | undefined]> = [];
    const config = testConfig({ upstreamRequestTimeoutMs: 500 });
    const upstream = {
      resolve: async () => ({
        url: `http://127.0.0.1:${port}`,
        password: undefined,
        source: "env" as const,
        generation: 3,
      }),
      markStale: (reason: string, generation?: number) => stale.push([reason, generation]),
      reprobe: () => undefined,
    } as unknown as UpstreamProcess;
    const client = new OpencodeClient(upstream, config, createLogger(config), createMetrics({ enabled: false }));

    await expect(client.getSession("ses_1")).rejects.toMatchObject({ code: "upstream_unreachable" });
    expect(stale).toHaveLength(1);
    expect(stale[0]?.[1]).toBe(3);
  });
});

// ------------------------------------------------------------------ B-06 ---

describe("B-06 malformed upstream error envelopes are validated", () => {
  it("ignores non-string fields and never marks the shared child stale", async () => {
    const url = await serve((_request, response) => {
      response.writeHead(500, { "content-type": "application/json" });
      response.end(
        JSON.stringify({
          type: { provider: "broken" },
          message: { nested: "not a string" },
          retryAfterMs: "soon",
        }),
      );
    });
    const upstream = clientFor(url);

    const error = await upstream.client.getSession("ses_1").catch((reason: unknown) => reason);

    expect(error).toBeInstanceOf(ApiError);
    const apiError = error as ApiError;
    // The upstream status decides the kind; a malformed discriminator must not.
    expect(apiError.status).toBe(502);
    expect(apiError.kind).toBe("upstream_error");
    expect(apiError.retryAfterMs).toBeUndefined();
    // A parse/validation mistake used to escape as a TypeError, which the client
    // classified as a network error and answered by SIGKILLing the shared child.
    expect(upstream.stale).toEqual([]);
  });

  it("still accepts a well-formed error envelope", async () => {
    const url = await serve((_request, response) => {
      response.writeHead(429, { "content-type": "application/json", "retry-after": "1" });
      response.end(JSON.stringify({ type: "provider.free-limit", message: "Free usage reached", retryAfterMs: 1_500 }));
    });
    const upstream = clientFor(url);

    const error = (await upstream.client.getSession("ses_1").catch((reason: unknown) => reason)) as ApiError;

    expect(error).toBeInstanceOf(ApiError);
    expect(error.status).toBe(429);
    expect(error.code).toBe("provider.free-limit");
    expect(error.message).toBe("Free usage reached");
    expect(error.retryAfterMs).toBe(1_500);
    expect(upstream.stale).toEqual([]);
  });
});

// ------------------------------------------------------------------ B-22 ---

describe("B-22 void upstream operations accept an empty 2xx body", () => {
  it("resolves interrupt() on 204 No Content", async () => {
    const url = await serve((_request, response) => {
      response.writeHead(204);
      response.end();
    });
    const upstream = clientFor(url);

    await expect(upstream.client.interrupt("ses_1")).resolves.toBeUndefined();
  });

  it("resolves deleteSession() on an empty 200", async () => {
    const url = await serve((_request, response) => {
      response.writeHead(200, { "content-type": "application/json" });
      response.end();
    });
    const upstream = clientFor(url);

    await expect(upstream.client.deleteSession("ses_1")).resolves.toBeUndefined();
  });

  it("still rejects an empty body for a data-returning call", async () => {
    const url = await serve((_request, response) => {
      response.writeHead(200, { "content-type": "application/json" });
      response.end();
    });
    const upstream = clientFor(url);

    await expect(upstream.client.getSession("ses_1")).rejects.toMatchObject({ code: "upstream_invalid_json" });
  });
});

// ------------------------------------------------------------------ I-11 ---

describe("I-11 Retry-After headers supply a missing retry hint", () => {
  async function retryAfter(
    headers: Record<string, string>,
    body: unknown = { type: "provider.rate-limit", message: "slow down" },
  ): Promise<ApiError> {
    const url = await serve((_request, response) => {
      response.writeHead(429, { "content-type": "application/json", ...headers });
      response.end(JSON.stringify(body));
    });
    const upstream = clientFor(url);
    return (await upstream.client.getSession("ses_1").catch((reason: unknown) => reason)) as ApiError;
  }

  it("parses delta-seconds", async () => {
    const error = await retryAfter({ "retry-after": "2" });
    expect(error.retryAfterMs).toBe(2_000);
    expect(error.status).toBe(429);
  });

  it("parses an HTTP-date relative to now", async () => {
    const target = new Date(Date.now() + 4_000).toUTCString();
    const error = await retryAfter({ "retry-after": target });
    expect(error.retryAfterMs).toBeGreaterThan(1_500);
    expect(error.retryAfterMs).toBeLessThanOrEqual(4_000);
  });

  it("prefers a body retryAfterMs over the header", async () => {
    const error = await retryAfter({ "retry-after": "9" }, {
      type: "provider.rate-limit",
      message: "slow down",
      retryAfterMs: 1_234,
    });
    expect(error.retryAfterMs).toBe(1_234);
  });

  it("ignores malformed or already-expired values", async () => {
    const invalid = await retryAfter({ "retry-after": "not-a-delay" });
    expect(invalid.retryAfterMs).toBeUndefined();
    const past = await retryAfter({ "retry-after": new Date(Date.now() - 60_000).toUTCString() });
    expect(past.retryAfterMs).toBeUndefined();
    const negative = await retryAfter({ "retry-after": "-5" });
    expect(negative.retryAfterMs).toBeUndefined();
  });

  it("bounds an absurd HTTP-date", async () => {
    const error = await retryAfter({ "retry-after": new Date(Date.now() + 365 * 24 * 3_600_000).toUTCString() });
    expect(error.retryAfterMs).toBeDefined();
    expect(error.retryAfterMs).toBeLessThanOrEqual(24 * 3_600_000);
  });
});

// ------------------------------------------------------------------ I-10 ---

/** Minimal fake client for `ModelRegistry` tests. */
function registryClient(overrides: {
  models: () => Promise<OpencodeModelInfo[]>;
  agents?: () => Promise<OpencodeAgentInfo[]>;
  providers: () => Promise<OpencodeProviderInfo[]>;
}): OpencodeClient {
  return {
    listModels: overrides.models,
    listProviders: overrides.providers,
    listAgents:
      overrides.agents ??
      (async (): Promise<OpencodeAgentInfo[]> => [
        { id: "build", name: "Build", mode: "primary", hidden: false, request: {} },
      ]),
  } as unknown as OpencodeClient;
}

function registry(client: OpencodeClient): ModelRegistry {
  const config = testConfig({ modelCacheTtlMs: 60_000 });
  return new ModelRegistry(client, config, createLogger(config));
}

const PROVIDER: OpencodeProviderInfo = {
  id: "opencode",
  name: "OpenCode",
  activation: "enabled",
  package: "@opencode/ai/providers/openai-compatible",
};

describe("I-10 provider discovery and forced refresh", () => {
  it("retries an empty provider list on a cold start", async () => {
    let providerCalls = 0;
    const client = registryClient({
      models: async () => defaultModels(),
      providers: async () => {
        providerCalls += 1;
        return providerCalls === 1 ? [] : [PROVIDER];
      },
    });

    const catalog = await registry(client).catalog();

    expect(providerCalls).toBeGreaterThan(1);
    expect(catalog.providers).toHaveLength(1);
    expect(catalog.providers[0]?.id).toBe("opencode");
  });

  it("queues a forced refresh behind an in-flight load instead of reusing it", async () => {
    let release!: (models: OpencodeModelInfo[]) => void;
    const firstModels = new Promise<OpencodeModelInfo[]>((resolve) => {
      release = resolve;
    });
    let modelCalls = 0;
    const client = registryClient({
      models: async () => {
        modelCalls += 1;
        if (modelCalls === 1) return await firstModels;
        return [{ ...defaultModels()[0]!, id: "refreshed", modelID: "refreshed" }];
      },
      providers: async () => [PROVIDER],
    });
    const models = registry(client);

    const initial = models.catalog();
    await tick();
    const forced = models.catalog(true);
    release(defaultModels());

    const [initialCatalog, forcedCatalog] = await Promise.all([initial, forced]);

    expect(initialCatalog.models[0]?.id).not.toBe("refreshed");
    // A forced refresh that joined the older in-flight load returned stale data
    // and never actually refreshed.
    expect(forcedCatalog.models[0]?.id).toBe("refreshed");
    expect(modelCalls).toBe(2);
  });
});
