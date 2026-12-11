/**
 * Regression tests for the sixth security pass (SEC1-SEC5, MED1-MED3).
 *
 * Every test pins a fix that is already in `src/`: it fails against the code
 * before that fix and passes now. The gateway cases drive the real Fastify app
 * through `buildServer(ctx)` and `app.inject()`; the media cases drive the real
 * resolver against a loopback fixture. No live OpenCode server or external
 * network is involved.
 *
 * Two process seams are replaced rather than the network or the filesystem:
 * `node:dns/promises` counts the lookups the resolver is allowed to have in
 * flight (SEC5), and `node:fs/promises` is made to report an in-root lexical
 * path for a file reached through a symlinked directory (MED3), so the
 * descriptor re-check is the only thing left that can refuse the read.
 */
import type { LookupAddress } from "node:dns";
import fsp from "node:fs/promises";
import http from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import type { FastifyRequest, LightMyRequestResponse } from "fastify";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { Config } from "../src/config.js";
import { ApiError } from "../src/errors.js";
import { chargeFailedAuth, createRateLimiters } from "../src/http/rateLimit.js";
import {
  createMediaBudget,
  resolveAttachment,
  resolveAttachments,
  setMediaLogger,
  type MediaBudget,
  type MediaSource,
} from "../src/media/resolve.js";
import { buildServer } from "../src/server.js";
import type { Attachment } from "../src/types/internal.js";
import { createTestContext, testConfig } from "./helpers/context.js";

/** 1x1 transparent PNG. */
const PNG_BASE64 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
const PNG_BUFFER = Buffer.from(PNG_BASE64, "base64");

/** Prefix of every series the scrape endpoint exposes. */
const SERIES_PREFIX = "opencode_api_";

/** Counters for the `node:dns/promises` double (SEC5). */
const dnsProbe = vi.hoisted(() => ({ concurrent: 0, maxConcurrent: 0 }));

vi.mock("node:dns/promises", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:dns/promises")>();
  const realDefault = (actual as unknown as { default?: Record<string, unknown> }).default ?? {};
  const lookup = async (): Promise<LookupAddress[]> => {
    dnsProbe.concurrent += 1;
    dnsProbe.maxConcurrent = Math.max(dnsProbe.maxConcurrent, dnsProbe.concurrent);
    try {
      // Slow enough that an unbounded caller overlaps observably.
      await new Promise((resolve) => setTimeout(resolve, 25));
      return [{ address: "127.0.0.1", family: 4 }];
    } finally {
      dnsProbe.concurrent -= 1;
    }
  };
  return { ...actual, lookup, default: { ...realDefault, lookup } };
});

/**
 * A `realpath()` that can be told to report the in-root lexical path for one
 * exact request (MED3), while every other call keeps the real behaviour.
 */
const fsProbe = vi.hoisted(() => ({ swap: undefined as { real: string; lexical: string } | undefined }));

vi.mock("node:fs/promises", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:fs/promises")>();
  const realDefault = (actual as unknown as { default?: Record<string, unknown> }).default ?? {};
  const realpath = async (target: string): Promise<string> => {
    const swap = fsProbe.swap;
    if (swap !== undefined && path.resolve(target) === swap.real) return swap.lexical;
    return actual.realpath(target);
  };
  return { ...actual, realpath, default: { ...realDefault, realpath } };
});

/** Wire body of an OpenAI-shaped error. */
interface OpenAiErrorBody {
  readonly error: {
    readonly message: string;
    readonly type: string;
    readonly code: string | null;
    readonly param: string | null;
  };
}

function openAiError(response: LightMyRequestResponse): OpenAiErrorBody {
  return response.json<OpenAiErrorBody>();
}

function config(overrides: Partial<Config> = {}): Config {
  return testConfig(overrides);
}

/** Resolve a source and return the `ApiError` it rejected with. */
async function mediaFailure(source: MediaSource, options: Config): Promise<ApiError> {
  try {
    await resolveAttachment(source, options);
  } catch (error) {
    if (error instanceof ApiError) return error;
    throw error;
  }
  throw new Error("expected the media resolution to fail");
}

/**
 * Wraps a budget and records the highest `usedBytes` the resolver ever observed.
 *
 * A `Proxy` cannot be used here: the budget methods read private fields through
 * `this`, and a proxy receiver would throw on that access.
 */
class ObservingBudget implements MediaBudget {
  readonly maxCount: number;
  readonly maxBytes: number;
  maxUsedBytes = 0;
  readonly #inner: MediaBudget;

  constructor(inner: MediaBudget) {
    this.#inner = inner;
    this.maxCount = inner.maxCount;
    this.maxBytes = inner.maxBytes;
    this.#observe();
  }

  #observe(): void {
    this.maxUsedBytes = Math.max(this.maxUsedBytes, this.#inner.usedBytes);
  }

  get usedCount(): number {
    this.#observe();
    return this.#inner.usedCount;
  }

  get usedBytes(): number {
    this.#observe();
    return this.#inner.usedBytes;
  }

  claimSlot(): boolean {
    this.#observe();
    const claimed = this.#inner.claimSlot();
    this.#observe();
    return claimed;
  }

  releaseSlot(): void {
    this.#inner.releaseSlot();
    this.#observe();
  }

  admit(bytes: number): boolean {
    this.#observe();
    const admitted = this.#inner.admit(bytes);
    this.#observe();
    return admitted;
  }
}

afterEach(() => {
  vi.restoreAllMocks();
  setMediaLogger(undefined);
  fsProbe.swap = undefined;
});

// --------------------------------------------------------------------- SEC1 ---

describe("SEC1 the public probes reject a declared body before Fastify parses it", () => {
  it("answers POST /health with a JSON payload with 400 invalid_request", async () => {
    const app = await buildServer(createTestContext());
    try {
      const response = await app.inject({
        method: "POST",
        url: "/health",
        headers: { "content-type": "application/json" },
        payload: { ping: "pong" },
      });

      // Before the fix the unmatched POST was answered 404 by the not-found
      // handler, with the payload buffered and parsed on the way there.
      expect(response.statusCode).toBe(400);
      const body = openAiError(response);
      expect(body.error.code).toBe("invalid_request");
      expect(body.error.message).toBe("This endpoint does not accept a request body.");
    } finally {
      await app.close();
    }
  });

  it("rejects a malformed body with the guard's code, not the parser's", async () => {
    const app = await buildServer(createTestContext());
    try {
      // A syntactically broken body is the point: had the JSON parser run before
      // the guard, the response would carry `FST_ERR_CTP_INVALID_JSON_BODY`.
      const response = await app.inject({
        method: "POST",
        url: "/health",
        headers: { "content-type": "application/json" },
        payload: "{",
      });

      expect(response.statusCode).toBe(400);
      expect(openAiError(response).error.code).toBe("invalid_request");
    } finally {
      await app.close();
    }
  });

  it.each(["/ready", "/healthz", "/"])("rejects a declared body on POST %s", async (url) => {
    const app = await buildServer(createTestContext());
    try {
      const response = await app.inject({
        method: "POST",
        url,
        headers: { "content-type": "application/json" },
        payload: { any: "body" },
      });

      expect(response.statusCode, url).toBe(400);
      expect(openAiError(response).error.code).toBe("invalid_request");
    } finally {
      await app.close();
    }
  });

  it("keeps a body-less GET /health at 200", async () => {
    const app = await buildServer(createTestContext());
    try {
      const plain = await app.inject({ method: "GET", url: "/health" });
      expect(plain.statusCode).toBe(200);

      // An explicit `content-length: 0` declares no bytes and must stay allowed.
      const empty = await app.inject({ method: "GET", url: "/health", headers: { "content-length": "0" } });
      expect(empty.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });
});

// --------------------------------------------------------------------- SEC2 ---

describe("SEC2 a malformed request target is charged to the failed-auth bucket", () => {
  it("throttles a malformed-URL loop from one address while the auth flow still answers 401", async () => {
    const app = await buildServer(createTestContext());
    try {
      const responses: LightMyRequestResponse[] = [];
      for (let index = 0; index < 20; index += 1) {
        responses.push(await app.inject({ method: "GET", url: "/%FF", remoteAddress: "198.51.100.11" }));
      }

      const statuses = responses.map((response) => response.statusCode);
      // The per-address failed-auth burst is 10: the first ten malformed targets
      // are rejected by the framework error handler, the rest by the throttle.
      expect(statuses.slice(0, 10)).toEqual(new Array<number>(10).fill(400));
      expect(statuses).toContain(429);

      const throttled = responses.find((response) => response.statusCode === 429);
      if (throttled === undefined) throw new Error("expected a throttled malformed target");
      expect(openAiError(throttled).error.code).toBe("rate_limit_exceeded");

      // Control: the same number of credential-less requests on a real route are
      // still answered by the authenticator. A distinct address per request keeps
      // each one inside its own per-address bucket, so a 429 here could only come
      // from a broken authentication path rather than from the charge under test.
      for (let index = 0; index < 20; index += 1) {
        const control = await app.inject({
          method: "GET",
          url: "/v1/models",
          remoteAddress: `203.0.113.${index + 1}`,
        });
        expect(control.statusCode, `control ${index}`).toBe(401);
        expect(openAiError(control).error.code).toBe("authentication_error");
      }
    } finally {
      await app.close();
    }
  });
});

// --------------------------------------------------------------------- SEC3 ---

describe("SEC3 an anonymous public /metrics is throttled with the request limiter off", () => {
  it("throttles repeated anonymous scrapes after the first 200", async () => {
    const ctx = createTestContext({
      config: { metricsEnabled: true, metricsPublic: true, rateLimitRpm: 0 },
    });
    const app = await buildServer(ctx);
    try {
      const first = await app.inject({ method: "GET", url: "/metrics", remoteAddress: "198.51.100.21" });
      expect(first.statusCode).toBe(200);

      let throttled: LightMyRequestResponse | undefined;
      for (let index = 0; index < 15 && throttled === undefined; index += 1) {
        const response = await app.inject({ method: "GET", url: "/metrics", remoteAddress: "198.51.100.21" });
        if (response.statusCode === 429) throttled = response;
        else expect(response.statusCode, `scrape ${index + 1}`).toBe(200);
      }

      if (throttled === undefined) throw new Error("expected an anonymous scrape to be throttled");
      expect(openAiError(throttled).error.code).toBe("rate_limit_exceeded");
    } finally {
      await app.close();
    }
  });

  it("keeps the anonymous bucket when the request limiter is enabled", async () => {
    // The bucket used to be selected only when `api.enabled` was false, so with a
    // non-zero `OPENCODE_RATE_LIMIT_RPM` an anonymous scrape was charged to the
    // api bucket instead: the documented 60 rpm / burst 10 policy never applied
    // and the rejection reported itself as `scope="api"` with the api message.
    const ctx = createTestContext({
      config: { metricsEnabled: true, metricsPublic: true, rateLimitRpm: 600, rateLimitBurst: 600 },
    });
    const app = await buildServer(ctx);
    try {
      let throttled: LightMyRequestResponse | undefined;
      for (let index = 0; index < 20 && throttled === undefined; index += 1) {
        const response = await app.inject({ method: "GET", url: "/metrics", remoteAddress: "198.51.100.23" });
        if (response.statusCode === 429) throttled = response;
        else expect(response.statusCode, `scrape ${index + 1}`).toBe(200);
      }

      if (throttled === undefined) throw new Error("expected the dedicated metrics bucket to throttle");
      const body = openAiError(throttled).error;
      expect(body.code).toBe("rate_limit_exceeded");
      expect(body.message).toContain("anonymous scrapes");

      const series = await ctx.metrics.registry.metrics();
      expect(series).toContain('opencode_api_rate_limit_rejections_total{scope="metrics"} 1');
    } finally {
      await app.close();
    }
  });

  it("leaves authenticated scrapes unthrottled when the api limiter is disabled", async () => {
    const ctx = createTestContext({
      config: { metricsEnabled: true, metricsPublic: false, rateLimitRpm: 0 },
    });
    const app = await buildServer(ctx);
    try {
      // The private endpoint is accountable through its credential, so the
      // always-on anonymous bucket must not apply to it.
      for (let index = 0; index < 15; index += 1) {
        const response = await app.inject({
          method: "GET",
          url: "/metrics",
          headers: { authorization: "Bearer test-key" },
          remoteAddress: "198.51.100.22",
        });
        expect(response.statusCode, `scrape ${index}`).toBe(200);
      }
    } finally {
      await app.close();
    }
  });
});

// --------------------------------------------------------------------- SEC4 ---

describe("SEC4 an unusable Authorization does not shadow a valid x-api-key", () => {
  it("accepts a valid x-api-key beside an unusable Basic Authorization", async () => {
    const app = await buildServer(createTestContext());
    try {
      // `base64("user:pass")` is not the documented `base64(<key>:)` form. Before
      // the fix `readApiKey()` returned `user` and the correct `x-api-key` beside
      // it was never consulted, so this answered 401.
      const response = await app.inject({
        method: "GET",
        url: "/v1/models",
        headers: {
          "x-api-key": "test-key",
          authorization: `Basic ${Buffer.from("user:pass", "utf8").toString("base64")}`,
        },
      });

      expect(response.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });

  it("still rejects an unusable credential presented on its own", async () => {
    const app = await buildServer(createTestContext());
    try {
      const basic = await app.inject({
        method: "GET",
        url: "/v1/models",
        headers: { authorization: `Basic ${Buffer.from("user:pass", "utf8").toString("base64")}` },
      });
      expect(basic.statusCode).toBe(401);

      const bearer = await app.inject({
        method: "GET",
        url: "/v1/models",
        headers: { authorization: "Bearer garbage" },
      });
      expect(bearer.statusCode).toBe(401);
    } finally {
      await app.close();
    }
  });

  /**
   * The precedence itself, pinned on purpose.
   *
   * Only an *unusable* `Authorization` value falls through to `x-api-key`: that is
   * the intermediary-injection case the module documents (a foreign `Basic` value
   * or a colon-less one). A non-empty `Bearer` value is a credential attempt, so it
   * is verified as the presented credential and a wrong one answers `401` rather
   * than being silently bypassed in favour of another header.
   */
  it("keeps the Authorization transport ahead of x-api-key", async () => {
    const app = await buildServer(createTestContext());
    try {
      const response = await app.inject({
        method: "GET",
        url: "/v1/models",
        headers: { "x-api-key": "test-key", authorization: "Bearer garbage" },
      });

      expect(response.statusCode).toBe(401);
    } finally {
      await app.close();
    }
  });
});

// --------------------------------------------------------------------- SEC5 ---

describe("SEC5 DNS lookups are capped process-wide", () => {
  it("keeps at most 8 lookups in flight and refuses every private answer", async () => {
    dnsProbe.concurrent = 0;
    dnsProbe.maxConcurrent = 0;
    const mediaConfig = config({ allowPrivateMediaUrls: false, mediaFetchTimeoutMs: 2_000 });

    const results = await Promise.allSettled(
      Array.from({ length: 20 }, () => resolveAttachment({ url: "http://example.test/a.png" }, mediaConfig)),
    );

    expect(results).toHaveLength(20);
    for (const result of results) {
      expect(result.status).toBe("rejected");
      if (result.status !== "rejected") throw new Error("expected every lookup to be refused");
      const reason: unknown = result.reason;
      expect(reason).toBeInstanceOf(ApiError);
      if (!(reason instanceof ApiError)) throw new Error("expected an ApiError");
      // 127.0.0.1 is private, so the guard refuses it on the validated answer.
      expect(reason.status).toBe(400);
      expect(reason.code).toBe("private_media_blocked");
    }

    // Before the fix every caller ran its own lookup: 20 concurrent calls meant
    // 20 concurrent `getaddrinfo` calls on the shared libuv threadpool.
    expect(dnsProbe.maxConcurrent).toBeGreaterThanOrEqual(1);
    expect(dnsProbe.maxConcurrent).toBeLessThanOrEqual(8);
  });
});

// --------------------------------------------------------------------- MED1 ---

describe("MED1 the attachment byte budget is charged when a download settles", () => {
  it("bounds network traffic when the first source stalls", async () => {
    const size = 64 * 1024;
    const body = Buffer.alloc(size, 7);
    let servedBytes = 0;

    const server = http.createServer((request, response) => {
      const route = (request.url ?? "/").split("?")[0] ?? "/";
      const send = (): void => {
        servedBytes += body.byteLength;
        response.writeHead(200, { "content-type": "application/octet-stream", "content-length": String(size) });
        response.end(body);
      };
      if (route === "/slow") setTimeout(send, 300);
      else send();
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as AddressInfo;

    const sources: MediaSource[] = Array.from({ length: 16 }, (_unused, index) => ({
      // The stalled head of the list is what used to defer the charge: every
      // remaining source downloaded in full before the ordered ledger ran.
      url: `http://127.0.0.1:${port}/${index === 0 ? "slow" : "fast"}?i=${index}`,
    }));
    const budget = new ObservingBudget(createMediaBudget({ maxCount: 16, maxBytes: size }));

    try {
      const result = await resolveAttachments(
        sources,
        config({
          allowPrivateMediaUrls: true,
          maxAttachmentBytes: size,
          maxAttachments: 16,
          mediaFetchTimeoutMs: 2_000,
        }),
        { budget },
      );

      expect(result.attachments).toHaveLength(1);
      expect(result.omitted).toHaveLength(15);
      for (const omission of result.omitted) expect(omission.reason).toBe("bytes");
      // One budget's worth of accepted bytes, and at most the worker pool's worth
      // of settled downloads; the fix served all 16 before admitting one.
      expect(servedBytes).toBeLessThanOrEqual(4 * size);
      expect(budget.maxUsedBytes).toBeLessThanOrEqual(size);
      expect(budget.usedBytes).toBeLessThanOrEqual(size);
    } finally {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});

// --------------------------------------------------------------------- MED2 ---

describe("MED2 a raw redirect Location is never logged verbatim", () => {
  it("logs a credential-free location and refuses the redirect", async () => {
    const location = "http://svc:hunter2@[not-a-host/obj?X-Amz-Signature=deadbeef";
    const server = http.createServer((_request, response) => {
      response.writeHead(302, { location });
      response.end();
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as AddressInfo;

    const captured: Array<{ details: Record<string, unknown>; message: string }> = [];
    setMediaLogger({
      debug: (details, message) => {
        captured.push({ details, message });
      },
    });

    try {
      const error = await mediaFailure(
        { url: `http://127.0.0.1:${port}/start` },
        config({ allowPrivateMediaUrls: true, mediaFetchTimeoutMs: 2_000 }),
      );

      // The raw header is not a parseable URL, so the failure lands on the
      // invalid-location branch — the one that used to log it verbatim.
      expect(error.status).toBe(400);
      expect(error.code).toBe("attachment_download_failed");
      expect(error.message).toBe("Attachment redirect returned an invalid location.");

      const entry = captured.find((item) => item.message === "attachment redirect returned an invalid location");
      if (entry === undefined) throw new Error("expected the redirect log entry");
      // The sanitised description keeps the authority and path, nothing else.
      expect(entry.details["location"]).toBe("http://[not-a-host/obj");

      const serialised = JSON.stringify(captured);
      expect(serialised).not.toContain("hunter2");
      expect(serialised).not.toContain("X-Amz-Signature");
      expect(serialised).not.toContain("deadbeef");
      expect(error.message).not.toContain("hunter2");
      expect(error.message).not.toContain("X-Amz-Signature");
    } finally {
      setMediaLogger(undefined);
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});

// --------------------------------------------------------------------- MED3 ---

describe("MED3 the opened descriptor is re-checked against the allowed roots", () => {
  it.skipIf(process.platform !== "linux")("refuses a file reached through a symlinked directory that points outside", async () => {
    const parent = await fsp.mkdtemp(path.join(os.tmpdir(), "opencode-api-sec6-med3-"));
    const outside = path.join(parent, "outside");
    const root = path.join(parent, "root");
    const secret = "sec6-secret-bytes";
    try {
      await fsp.mkdir(outside);
      await fsp.mkdir(root);
      await fsp.writeFile(path.join(outside, "f"), secret);
      await fsp.symlink(outside, path.join(root, "link"));

      const requested = path.join(root, "link", "f");
      // `realpath()` reports the in-root lexical path even though the kernel
      // follows `link` outside the root: this is the swap between the check and
      // the open, and only the descriptor's own path can catch it.
      fsProbe.swap = { real: requested, lexical: requested };

      let resolved: Attachment | undefined;
      let failure: ApiError | undefined;
      try {
        resolved = await resolveAttachment(
          { path: requested },
          config({ allowLocalFiles: true, allowedFileRoots: [root] }),
        );
      } catch (error) {
        if (error instanceof ApiError) failure = error;
        else throw error;
      }

      expect(resolved).toBeUndefined();
      if (failure === undefined) throw new Error("expected the local file to be refused");
      expect(failure.status).toBe(400);
      expect(["attachment_path_forbidden", "invalid_attachment"]).toContain(failure.code);
      expect(failure.code).toBe("attachment_path_forbidden");
      expect(JSON.stringify(resolved ?? {})).not.toContain(Buffer.from(secret, "utf8").toString("base64"));
      expect(JSON.stringify(failure.message)).not.toContain(secret);
    } finally {
      fsProbe.swap = undefined;
      await fsp.rm(parent, { recursive: true, force: true });
    }
  });

  it("still resolves an ordinary file directly inside the root", async () => {
    const root = await fsp.mkdtemp(path.join(os.tmpdir(), "opencode-api-sec6-med3-ok-"));
    try {
      await fsp.writeFile(path.join(root, "plain.png"), PNG_BUFFER);

      const attachment = await resolveAttachment(
        { path: path.join(root, "plain.png") },
        config({ allowLocalFiles: true, allowedFileRoots: [root] }),
      );

      expect(attachment.size).toBe(PNG_BUFFER.byteLength);
      expect(attachment.data).toBe(PNG_BASE64);
    } finally {
      await fsp.rm(root, { recursive: true, force: true });
    }
  });
});

// --------------------------------------------------------------------- P1-5 ---

const AUTH = { authorization: "Bearer test-key" };

describe("P1-5 the failed-auth throttle is metered with its own scope", () => {
  it("counts a throttled authentication attempt as scope=auth", async () => {
    // `OPENCODE_RATE_LIMIT_RPM=0` keeps meaning "no request limiter", so the only
    // bucket involved is the always-on failed-auth one.
    const ctx = createTestContext({ config: { metricsEnabled: true, rateLimitRpm: 0, rateLimitBurst: 0 } });
    const app = await buildServer(ctx);
    try {
      for (let index = 0; index < 11; index += 1) {
        await app.inject({
          method: "GET",
          url: "/v1/models",
          headers: { authorization: "Bearer wrong-key" },
          remoteAddress: "198.51.100.51",
        });
      }

      const report = await app.inject({ method: "GET", url: "/metrics", headers: AUTH });
      expect(report.statusCode).toBe(200);
      // Before the fix `chargeFailedAuth()` threw the 429 without touching
      // `rate_limit_rejections_total`, so credential guessing had no series.
      expect(report.body).toContain(`${SERIES_PREFIX}rate_limit_rejections_total{scope="auth"} 1`);
    } finally {
      await app.close();
    }
  });

  it("labels an anonymous /metrics rejection with the metrics bucket, not api", async () => {
    const ctx = createTestContext({
      config: { metricsEnabled: true, metricsPublic: true, rateLimitRpm: 0 },
    });
    const app = await buildServer(ctx);
    try {
      let throttled = false;
      for (let index = 0; index < 15 && !throttled; index += 1) {
        const response = await app.inject({ method: "GET", url: "/metrics", remoteAddress: "198.51.100.61" });
        if (response.statusCode === 429) throttled = true;
        else expect(response.statusCode, `scrape ${index + 1}`).toBe(200);
      }
      expect(throttled, "expected an anonymous scrape to be throttled").toBe(true);

      // A general key is a distinct bucket identity, so this scrape is allowed
      // even though the anonymous bucket for the address is drained.
      const report = await app.inject({ method: "GET", url: "/metrics", headers: AUTH, remoteAddress: "198.51.100.62" });
      expect(report.statusCode).toBe(200);
      // The dedicated anonymous bucket used to be counted as `scope="api"`.
      expect(report.body).toContain(`${SERIES_PREFIX}rate_limit_rejections_total{scope="metrics"} 1`);
      expect(report.body).not.toContain(`${SERIES_PREFIX}rate_limit_rejections_total{scope="api"}`);
    } finally {
      await app.close();
    }
  });

  it("labels a rejection from the global failed-auth ceiling as auth_global", async () => {
    const ctx = createTestContext({ config: { metricsEnabled: true } });
    const limiters = createRateLimiters(ctx.config, undefined, (scope) => {
      ctx.metrics.rateLimitRejections.inc({ scope });
    });

    // Every attempt comes from a fresh address, so the per-address bucket never
    // rejects: only the global ceiling can, and the metric must name that bucket
    // so an operator can tell a single noisy address from a deployment-wide flood.
    let rejection: string | undefined;
    for (let index = 0; index < limiters.authGlobal.burst + 50; index += 1) {
      const attempt = { ip: `198.51.${Math.floor(index / 250)}.${index % 250}` } as unknown as FastifyRequest;
      try {
        chargeFailedAuth(limiters, attempt);
      } catch (error) {
        rejection = error instanceof Error ? error.message : String(error);
        break;
      }
    }
    expect(rejection, "the global ceiling never rejected an attempt").toMatch(/across all addresses/);

    const snapshot = await ctx.metrics.rateLimitRejections.get();
    const global = snapshot.values.find((value) => value.labels["scope"] === "auth_global");
    expect(global?.value).toBe(1);
    expect(snapshot.values.find((value) => value.labels["scope"] === "auth")).toBeUndefined();
  });
});

// --------------------------------------------------------------------- P1-6 ---

describe("P1-6 a framework rejection mirrors the limiter's retry-after", () => {
  it("answers a throttled malformed target with retry-after", async () => {
    const app = await buildServer(createTestContext());
    try {
      let throttled: LightMyRequestResponse | undefined;
      for (let index = 0; index < 14 && throttled === undefined; index += 1) {
        const response = await app.inject({ method: "GET", url: "/%FF", remoteAddress: "198.51.100.71" });
        if (response.statusCode === 429) throttled = response;
      }
      if (throttled === undefined) throw new Error("expected a throttled malformed target");

      // `docs/API.md` promises `retry-after` on every gateway 429. The
      // `frameworkErrors` path rendered its own response and dropped the header
      // the shared error handler adds.
      expect(throttled.headers["retry-after"]).toBeDefined();
      expect(Number(throttled.headers["retry-after"])).toBeGreaterThanOrEqual(1);
      expect(openAiError(throttled).error.code).toBe("rate_limit_exceeded");
    } finally {
      await app.close();
    }
  });
});
