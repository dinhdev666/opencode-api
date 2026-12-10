/**
 * HTTP metrics tests that need a REAL socket.
 *
 * `app.inject()` completes the response inside Fastify's injection harness, so it
 * cannot abort one mid-flight. Fastify runs the `onResponse` hook from the raw
 * response's `finish`/`error` listeners, so a response whose socket is destroyed
 * before `end()` never runs it and produced no `http_requests_total` sample and
 * no duration observation at all — exactly the client-disconnect traffic an
 * operator wants to see. The cases below therefore listen on an ephemeral port
 * and drive the gateway with `node:http`.
 *
 * The scrape uses the documented `GET /metrics` surface, like `test/metrics.test.ts`.
 */
import http from "node:http";
import type { AddressInfo } from "node:net";
import { describe, expect, it } from "vitest";
import type { AppContext, CompletionRunner } from "../src/context.js";
import { buildServer } from "../src/server.js";
import { EMPTY_USAGE } from "../src/types/internal.js";
import { createTestContext } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
/** Prefix of every series the scrape endpoint exposes. */
const SERIES_PREFIX = "opencode_api_";

/** Sum of every `http_requests_total` sample carrying all of `labels`. */
function counterTotal(text: string, labels: Record<string, string>): number {
  return sumSamples(`${SERIES_PREFIX}http_requests_total{`, text, labels);
}

/** Count of `http_request_duration_seconds_count` samples carrying all of `labels`. */
function durationCount(text: string, labels: Record<string, string>): number {
  return sumSamples(`${SERIES_PREFIX}http_request_duration_seconds_count{`, text, labels);
}

function sumSamples(prefix: string, text: string, labels: Record<string, string>): number {
  let total = 0;
  for (const line of text.split("\n")) {
    if (!line.startsWith(prefix)) continue;
    if (!Object.entries(labels).every(([name, value]) => line.includes(`${name}="${value}"`))) continue;
    const value = Number(line.slice(line.lastIndexOf(" ") + 1).trim());
    if (Number.isFinite(value)) total += value;
  }
  return total;
}

/** Read the exposition of a metrics-enabled app. */
async function scrape(app: Awaited<ReturnType<typeof buildServer>>): Promise<string> {
  const response = await app.inject({ method: "GET", url: "/metrics", headers: AUTH });
  expect(response.statusCode).toBe(200);
  return response.body;
}

/** Listen on an ephemeral loopback port and report it. */
async function listen(app: Awaited<ReturnType<typeof buildServer>>): Promise<number> {
  await app.listen({ host: "127.0.0.1", port: 0 });
  return (app.server.address() as AddressInfo).port;
}

/** One real GET; the response is fully consumed before resolving. */
function get(port: number, path: string): Promise<number> {
  return new Promise<number>((resolve, reject) => {
    const request = http.request(
      // `connection: close` makes the server socket close right after the
      // response, so both `finish` and `close` are observed by this test.
      { host: "127.0.0.1", port, method: "GET", path, headers: { ...AUTH, connection: "close" } },
      (response) => {
        response.resume();
        response.on("end", () => resolve(response.statusCode ?? 0));
      },
    );
    request.on("error", reject);
    request.end();
  });
}

describe("HTTP metrics account for a request whose socket dies before it is answered", () => {
  it("records a client that destroys its socket mid-SSE", async () => {
    const base = createTestContext({ config: { metricsEnabled: true } });
    let releaseStream: () => void = () => undefined;
    const streamGate = new Promise<void>((resolve) => {
      releaseStream = resolve;
    });
    // A runner that opens the SSE head and then parks inside the turn: the
    // response is never ended, so only the socket's `close` can account for it.
    const runner: CompletionRunner = {
      run: async function* (request) {
        yield {
          kind: "start",
          sessionId: "ses_abort",
          messageId: "msg_abort",
          model: request.model,
          agent: "build",
          reusedSession: false,
          reasoningEnabled: false,
        };
        yield { kind: "text_delta", text: "partial", ordinal: 0 };
        await streamGate;
        yield { kind: "end", finishReason: "stop", usage: { ...EMPTY_USAGE }, messageId: "msg_abort" };
      },
      collect: async () => {
        throw new Error("the buffered path is not used in this test");
      },
    };
    const ctx: AppContext = { ...base, completion: runner };
    const app = await buildServer(ctx);
    const port = await listen(app);
    try {
      await new Promise<void>((resolve) => {
        const request = http.request(
          {
            host: "127.0.0.1",
            port,
            method: "POST",
            path: "/v1/chat/completions",
            headers: { ...AUTH, "content-type": "application/json" },
          },
          (response) => {
            // The first frame is out; the reader then disappears.
            response.once("data", () => {
              response.destroy();
              resolve();
            });
            response.on("error", () => resolve());
          },
        );
        request.on("error", () => resolve());
        request.end(
          JSON.stringify({ model: "opencode/big-pickle", stream: true, messages: [{ role: "user", content: "hi" }] }),
        );
      });

      // Give the server a moment to observe the teardown before scraping.
      await new Promise((resolve) => setTimeout(resolve, 150));

      const text = await scrape(app);
      // Before the fix the counter and the histogram were both empty for this
      // request: the only writer was the `onResponse` hook, which never ran.
      expect(
        counterTotal(text, { method: "POST", route: "/v1/chat/completions", status: "200" }),
      ).toBeGreaterThanOrEqual(1);
      expect(
        durationCount(text, { method: "POST", route: "/v1/chat/completions", status: "200" }),
      ).toBeGreaterThanOrEqual(1);
    } finally {
      releaseStream();
      await app.close();
    }
  });
});

describe("HTTP metrics account for a request the router rejected", () => {
  it("observes both the counter and the duration for GET /%FF", async () => {
    const base = createTestContext({ config: { metricsEnabled: true } });
    const app = await buildServer(base);
    try {
      const rejected = await app.inject({ method: "GET", url: "/%FF", remoteAddress: "198.51.100.41" });
      expect(rejected.statusCode).toBe(400);

      const text = await scrape(app);
      const labels = { method: "GET", route: "unmatched", status: "400" };
      // The counter existed before the fix; the duration observation did not,
      // although the framework path's comment claimed "counter/duration".
      expect(counterTotal(text, labels)).toBeGreaterThanOrEqual(1);
      expect(durationCount(text, labels)).toBeGreaterThanOrEqual(1);
    } finally {
      await app.close();
    }
  });
});

describe("HTTP metrics count a completed request exactly once", () => {
  it("does not double count when both `finish` and `close` fire", async () => {
    const base = createTestContext({ config: { metricsEnabled: true } });
    const app = await buildServer(base);
    const port = await listen(app);
    try {
      const before = await scrape(app);
      expect(await get(port, "/health")).toBe(200);
      // The socket closes right after the response, so the `close` fallback runs
      // after the `onResponse` hook and must be a no-op.
      await new Promise((resolve) => setTimeout(resolve, 100));
      const after = await scrape(app);

      const labels = { method: "GET", route: "/health", status: "200" };
      expect(counterTotal(after, labels) - counterTotal(before, labels)).toBe(1);
      expect(durationCount(after, labels) - durationCount(before, labels)).toBe(1);
    } finally {
      await app.close();
    }
  });
});
