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
import { createMetrics } from "../src/metrics/registry.js";
import { OpencodeClient } from "../src/upstream/client.js";
import type { UpstreamProcess } from "../src/upstream/process.js";
import { testConfig } from "./helpers/context.js";

interface FakeUpstream {
  url: string;
  client: OpencodeClient;
  close: () => Promise<void>;
}

const open: FakeUpstream[] = [];

/** Start a server that accepts the request and never answers. */
async function hangingUpstream(upstreamRequestTimeoutMs: number): Promise<FakeUpstream> {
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

  const client = new OpencodeClient(upstream, config, log, metrics);
  const item: FakeUpstream = {
    url: `http://127.0.0.1:${port}`,
    client,
    close: async () => {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
  open.push(item);
  return item;
}

afterEach(async () => {
  while (open.length > 0) {
    const item = open.pop();
    if (item) await item.close();
  }
});

describe("OpencodeClient", () => {
  it("reports its own request timeout as a 504", async () => {
    const upstream = await hangingUpstream(150);

    await expect(upstream.client.listModels()).rejects.toMatchObject({
      status: 504,
      kind: "timeout_error",
      code: "upstream_timeout",
    });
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
  });
});