/**
 * Eleventh audit pass — platform hardening regressions.
 *
 * Each describe pins one proposal: log redaction (B-03), idempotency
 * representation headers (B-08), shared data-URI validation (B-13), upstream
 * URL validation (B-23), ledger cost presence (B-28), admin cooldowns (B-29),
 * limiter eviction fairness (I-08), shutdown drain (I-09), the `/health`
 * snapshot (I-12) and weak-credential warnings (I-13).
 */
import { Writable } from "node:stream";
import pino from "pino";
import { describe, expect, it, vi } from "vitest";
import { loadConfig, resetConfigCache, shortCredentialWarnings } from "../src/config.js";
import type { AppContext } from "../src/context.js";
import { ApiError } from "../src/errors.js";
import { TokenBucketLimiter } from "../src/http/rateLimit.js";
import { shutdown, type ShutdownApp, type ShutdownDeps } from "../src/http/shutdown.js";
import { loggerOptions } from "../src/logger.js";
import { assertEncodedSourceValid, resolveAttachment } from "../src/media/resolve.js";
import { buildServer } from "../src/server.js";
import type { UpstreamEndpoint, UpstreamStatus } from "../src/upstream/process.js";
import { UsageLedger } from "../src/usage/ledger.js";
import { createTestContext, defaultScript } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/seaglass-alpha-free";
const CHAT = { model: MODEL, messages: [{ role: "user", content: "hello" }] };

/** Capture every line a pino logger writes to an in-memory destination. */
function captureLog(
  config: ReturnType<typeof createTestContext>["config"],
  emit: (log: pino.Logger) => void,
): string {
  const lines: string[] = [];
  const stream = new Writable({
    write(chunk: Buffer | string, _encoding, callback) {
      lines.push(typeof chunk === "string" ? chunk : chunk.toString("utf8"));
      callback();
    },
  });
  const log = pino(loggerOptions(config), stream);
  emit(log);
  return lines.join("");
}

describe("B-03 structured error logs never carry upstream bodies or details", () => {
  it("allow-lists useful ApiError fields and omits upstreamBody and details", () => {
    const config = createTestContext({ config: { logLevel: "error" } }).config;
    const error = new ApiError(502, "upstream_error", "upstream failed", {
      code: "upstream_failed",
      upstreamStatus: 500,
      upstreamBody: '{"authorization":"Bearer secret-token"}',
      details: { prompt: "prompt-secret" },
      cause: new Error("socket reset with secret-token"),
    });

    const captured = captureLog(config, (log) => {
      log.error({ err: error }, "request failed");
    });
    const record = JSON.parse(captured.trim()) as { err?: Record<string, unknown> };

    expect(record.err).toMatchObject({
      type: "ApiError",
      message: "upstream failed",
      code: "upstream_failed",
      status: 502,
      kind: "upstream_error",
    });
    expect(typeof record.err?.["stack"]).toBe("string");
    expect(captured).not.toContain("secret-token");
    expect(captured).not.toContain("prompt-secret");
    expect(captured).not.toContain("upstreamBody");
    expect(captured).not.toContain('"details"');
  });

  it("allow-lists fields of arbitrary Errors with enumerable extras", () => {
    const config = createTestContext({ config: { logLevel: "error" } }).config;
    const error = Object.assign(new Error("plain failure"), {
      code: "E_UPSTREAM",
      status: 503,
      upstreamBody: '{"authorization":"Bearer secret-token"}',
      details: { prompt: "prompt-secret" },
    });

    const captured = captureLog(config, (log) => {
      log.error({ err: error }, "request failed");
    });
    const record = JSON.parse(captured.trim()) as { err?: Record<string, unknown> };

    expect(record.err).toMatchObject({ message: "plain failure", code: "E_UPSTREAM", status: 503 });
    expect(typeof record.err?.["stack"]).toBe("string");
    expect(captured).not.toContain("secret-token");
    expect(captured).not.toContain("prompt-secret");
  });

  it("redacts raw upstreamBody and details fields even outside the err key", () => {
    const config = createTestContext({ config: { logLevel: "error" } }).config;
    const captured = captureLog(config, (log) => {
      log.error(
        {
          upstreamBody: '{"authorization":"Bearer secret-token"}',
          details: { prompt: "prompt-secret" },
          nested: { upstreamBody: "nested-body-secret", details: { prompt: "nested-prompt-secret" } },
        },
        "raw context",
      );
    });

    expect(captured).toContain("raw context");
    expect(captured).not.toContain("secret-token");
    expect(captured).not.toContain("prompt-secret");
    expect(captured).not.toContain("nested-body-secret");
    expect(captured).not.toContain("nested-prompt-secret");
  });

  it("keeps the Fastify error handler line free of upstream bodies and details", async () => {
    const ctx = createTestContext({
      config: { logLevel: "error" },
      script: () => [
        {
          kind: "error",
          error: new ApiError(502, "upstream_error", "Upstream exploded", {
            code: "upstream_failed",
            upstreamBody: '{"authorization":"Bearer secret-token"}',
            details: { prompt: "prompt-secret" },
          }),
        },
      ],
    });
    const lines: string[] = [];
    const stream = new Writable({
      write(chunk: Buffer | string, _encoding, callback) {
        lines.push(typeof chunk === "string" ? chunk : chunk.toString("utf8"));
        callback();
      },
    });
    const log = pino(loggerOptions(ctx.config), stream);
    const app = await buildServer({ ...ctx, log });
    try {
      const response = await app.inject({ method: "POST", url: "/v1/chat/completions", headers: AUTH, payload: CHAT });
      expect(response.statusCode).toBe(502);
    } finally {
      await app.close();
    }

    const capturedServer = lines.join("");
    expect(capturedServer).toContain("request failed");
    expect(capturedServer).toContain("upstream_failed");
    expect(capturedServer).not.toContain("secret-token");
    expect(capturedServer).not.toContain("prompt-secret");
    expect(capturedServer).not.toContain("upstreamBody");
  });
});

describe("B-08 idempotency replay only restores representation headers", () => {
  it("answers each replaying origin with its own CORS headers", async () => {
    let runs = 0;
    const ctx = createTestContext({
      config: { corsOrigins: ["https://a.example", "https://b.example"] },
      script: (request) => {
        runs += 1;
        return defaultScript(request);
      },
    });
    const app = await buildServer(ctx);
    try {
      const first = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "cors-1", origin: "https://a.example" },
        payload: CHAT,
      });
      expect(first.statusCode).toBe(200);
      expect(first.headers["access-control-allow-origin"]).toBe("https://a.example");

      const second = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "cors-1", origin: "https://b.example" },
        payload: CHAT,
      });
      expect(second.statusCode).toBe(200);
      expect(second.headers["idempotency-replayed"]).toBe("true");
      expect(second.headers["access-control-allow-origin"]).toBe("https://b.example");
      expect(second.headers["content-type"]).toContain("application/json");
      expect(second.body).toBe(first.body);
      expect(runs).toBe(1);
    } finally {
      await app.close();
    }
  });

  it("does not replay a stale retry-after from a cached terminal error", async () => {
    let runs = 0;
    const ctx = createTestContext({
      script: () => {
        runs += 1;
        return [
          {
            kind: "error",
            error: new ApiError(429, "rate_limit_error", "Slow down.", {
              code: "rate_limit_exceeded",
              retryAfterMs: 60_000,
            }),
          },
        ];
      },
    });
    const app = await buildServer(ctx);
    try {
      const first = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "retry-1" },
        payload: CHAT,
      });
      expect(first.statusCode).toBe(429);
      expect(first.headers["retry-after"]).toBe("60");

      const second = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "retry-1" },
        payload: CHAT,
      });
      expect(second.statusCode).toBe(429);
      expect(second.headers["idempotency-replayed"]).toBe("true");
      expect(second.headers["retry-after"]).toBeUndefined();
      expect(second.body).toBe(first.body);
      expect(runs).toBe(1);
    } finally {
      await app.close();
    }
  });
});

describe("B-13 shared data-URI validation", () => {
  it("rejects malformed percent escapes on the validation-only path", () => {
    expect(() =>
      assertEncodedSourceValid({ dataUri: "data:text/plain,hello%ZZworld" }, "messages", 1024),
    ).toThrowError(expect.objectContaining({ code: "invalid_attachment", status: 400 }));
  });

  it("measures decoded UTF-8 bytes, not encoded characters, against the cap", async () => {
    const config = createTestContext({ config: { maxAttachmentBytes: 10 } }).config;
    const source = { dataUri: "data:text/plain,aaaaaaaaaaaaaaaaaaaa" };

    expect(() => assertEncodedSourceValid(source, "messages", 10)).toThrowError(
      expect.objectContaining({ code: "attachment_too_large", status: 400 }),
    );
    await expect(resolveAttachment(source, config, { field: "messages" })).rejects.toMatchObject({
      code: "attachment_too_large",
      status: 400,
    });
  });

  it("accepts a non-base64 data URI within the decoded byte budget", async () => {
    const config = createTestContext({ config: { maxAttachmentBytes: 11 } }).config;
    const source = { dataUri: "data:text/plain,hello%20world" };

    expect(() => assertEncodedSourceValid(source, "messages", 11)).not.toThrow();
    await expect(resolveAttachment(source, config, { field: "messages" })).resolves.toMatchObject({ size: 11 });
  });

  it("keeps count_tokens parity with /v1/messages for non-base64 data URIs", async () => {
    const ctx = createTestContext({ config: { maxAttachmentBytes: 10 } });
    const app = await buildServer(ctx);
    try {
      for (const url of ["data:text/plain,hello%ZZworld", "data:text/plain,aaaaaaaaaaaaaaaaaaaa"]) {
        const payload = {
          model: MODEL,
          max_tokens: 16,
          messages: [{ role: "user", content: [{ type: "image", source: { type: "url", url } }] }],
        };
        const counted = await app.inject({
          method: "POST",
          url: "/v1/messages/count_tokens",
          headers: { ...AUTH, "content-type": "application/json" },
          payload,
        });
        const turned = await app.inject({
          method: "POST",
          url: "/v1/messages",
          headers: { ...AUTH, "content-type": "application/json" },
          payload,
        });
        expect(counted.statusCode, url).toBe(400);
        expect(counted.statusCode, url).toBe(turned.statusCode);
      }
    } finally {
      await app.close();
    }
  });
});

describe("B-23 OPENCODE_SERVER_URL accepts only credential-free http(s) roots", () => {
  function withServerUrl<T>(value: string | undefined, run: () => T): T {
    const previous = process.env["OPENCODE_SERVER_URL"];
    if (value === undefined) delete process.env["OPENCODE_SERVER_URL"];
    else process.env["OPENCODE_SERVER_URL"] = value;
    resetConfigCache();
    try {
      return run();
    } finally {
      if (previous === undefined) delete process.env["OPENCODE_SERVER_URL"];
      else process.env["OPENCODE_SERVER_URL"] = previous;
      resetConfigCache();
    }
  }

  it.each([
    "ftp://10.0.0.5:20124",
    "ws://10.0.0.5:20124",
    "http://10.0.0.5:20124/base",
    "http://10.0.0.5:20124/base/",
    "http://10.0.0.5:20124/?token=secret",
    "http://10.0.0.5:20124/#fragment",
    "http://10.0.0.5:20124?",
    "http://10.0.0.5:20124#",
  ])("rejects %s without echoing the value", (url) => {
    withServerUrl(url, () => {
      let thrown: Error | undefined;
      try {
        loadConfig();
      } catch (error) {
        thrown = error as Error;
      }
      expect(thrown?.message).toMatch(/OPENCODE_SERVER_URL/);
      expect(thrown?.message).not.toContain("secret");
      expect(thrown?.message).not.toContain("10.0.0.5");
      expect(thrown?.message).not.toContain("token=");
    });
  });

  it("accepts http and https roots and normalises a trailing slash", () => {
    withServerUrl("https://10.0.0.5:20124", () => {
      expect(loadConfig().upstreamUrl).toBe("https://10.0.0.5:20124");
    });
    withServerUrl("http://10.0.0.5:20124/", () => {
      expect(loadConfig().upstreamUrl).toBe("http://10.0.0.5:20124");
    });
  });
});

describe("B-28 usage ledger tracks reported cost presence", () => {
  it("counts a reported zero cost as reported without changing the total", () => {
    const ledger = new UsageLedger();
    ledger.record({ outcome: "success", keyFingerprint: "k", surface: "openai-chat", model: MODEL, cost: 0 });
    expect(ledger.snapshot().totals).toMatchObject({ turns: 1, cost: 0, costReportedTurns: 1 });
  });

  it("distinguishes absent cost from zero cost and sums positive costs", () => {
    const ledger = new UsageLedger();
    ledger.record({ outcome: "success", keyFingerprint: "k", surface: "openai-chat", model: MODEL });
    ledger.record({ outcome: "success", keyFingerprint: "k", surface: "openai-chat", model: MODEL, cost: 0 });
    ledger.record({ outcome: "success", keyFingerprint: "k", surface: "openai-chat", model: MODEL, cost: 0.25 });
    ledger.record({ outcome: "success", keyFingerprint: "k", surface: "openai-chat", model: MODEL, cost: -1 });
    ledger.record({ outcome: "success", keyFingerprint: "k", surface: "openai-chat", model: MODEL, cost: Number.NaN });
    const snapshot = ledger.snapshot();
    expect(snapshot.totals.cost).toBe(0.25);
    expect(snapshot.totals.costReportedTurns).toBe(2);
    expect(snapshot.byModel[MODEL]?.costReportedTurns).toBe(2);
    expect(snapshot.bySurface["openai-chat"]?.costReportedTurns).toBe(2);
    expect(snapshot.byKey["k"]?.costReportedTurns).toBe(2);
  });
});

describe("B-29 admin cooldowns are consumed only by successful operations", () => {
  it("allows an immediate retry after a failed upstream restart", async () => {
    const base = createTestContext({ config: { upstreamRestartCooldownMs: 60_000 } });
    let attempts = 0;
    const ctx: AppContext = {
      ...base,
      upstream: {
        ...base.upstream,
        invalidate: async (): Promise<void> => undefined,
        stop: async (): Promise<void> => undefined,
        resolve: async (): Promise<UpstreamEndpoint> => {
          attempts += 1;
          if (attempts === 1) throw new Error("resolve failed");
          return { url: "http://127.0.0.1:20222", password: "rotated", source: "spawned", pid: 987 };
        },
      } as unknown as AppContext["upstream"],
    };
    const app = await buildServer(ctx);
    try {
      const first = await app.inject({ method: "POST", url: "/admin/upstream/restart", headers: AUTH });
      expect(first.statusCode).toBe(500);

      const second = await app.inject({ method: "POST", url: "/admin/upstream/restart", headers: AUTH });
      expect(second.statusCode).toBe(200);
      expect(second.json()).toEqual({ url: "http://127.0.0.1:20222", source: "spawned", pid: 987 });
      expect(attempts).toBe(2);

      const third = await app.inject({ method: "POST", url: "/admin/upstream/restart", headers: AUTH });
      expect(third.statusCode).toBe(429);
      expect(third.json().error.code).toBe("rate_limit_exceeded");
    } finally {
      await app.close();
    }
  });

  it("allows an immediate retry after a failed event reconnect", async () => {
    const ctx = createTestContext({ config: { upstreamRestartCooldownMs: 60_000 } });
    const app = await buildServer(ctx);
    const stop = vi
      .spyOn(ctx.events, "stop")
      .mockRejectedValueOnce(new Error("stop failed"))
      .mockResolvedValue(undefined);
    const start = vi.spyOn(ctx.events, "start").mockImplementation(() => undefined);
    try {
      const first = await app.inject({ method: "POST", url: "/admin/events/reconnect", headers: AUTH });
      expect(first.statusCode).toBe(500);

      const second = await app.inject({ method: "POST", url: "/admin/events/reconnect", headers: AUTH });
      expect(second.statusCode).toBe(200);
      expect(stop).toHaveBeenCalledTimes(2);
      expect(start).toHaveBeenCalledTimes(1);

      const third = await app.inject({ method: "POST", url: "/admin/events/reconnect", headers: AUTH });
      expect(third.statusCode).toBe(429);
    } finally {
      await app.close();
    }
  });

  it("rejects a concurrent restart as in-flight without consuming the cooldown", async () => {
    const base = createTestContext({ config: { upstreamRestartCooldownMs: 60_000 } });
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let started: (() => void) | undefined;
    const began = new Promise<void>((resolve) => {
      started = resolve;
    });
    let resolves = 0;
    const ctx: AppContext = {
      ...base,
      upstream: {
        ...base.upstream,
        invalidate: async (): Promise<void> => undefined,
        stop: async (): Promise<void> => undefined,
        resolve: async (): Promise<UpstreamEndpoint> => {
          resolves += 1;
          started?.();
          await gate;
          return { url: "http://127.0.0.1:20222", password: "rotated", source: "spawned", pid: 987 };
        },
      } as unknown as AppContext["upstream"],
    };
    const app = await buildServer(ctx);
    try {
      const first = app.inject({ method: "POST", url: "/admin/upstream/restart", headers: AUTH });
      await began;
      const second = await app.inject({ method: "POST", url: "/admin/upstream/restart", headers: AUTH });
      expect(second.statusCode).toBe(429);
      expect(second.json().error.code).toBe("operation_in_progress");
      expect(resolves).toBe(1);
      release?.();
      expect((await first).statusCode).toBe(200);
    } finally {
      release?.();
      await app.close();
    }
  });
});

describe("I-08 rate-limit buckets evict least-recently-used keys", () => {
  it("keeps a recently used bucket when an untouched one is older", () => {
    const limiter = new TokenBucketLimiter({ rpm: 60, burst: 1, maxBuckets: 2 });
    expect(limiter.take("a")).toBeUndefined();
    expect(limiter.take("b")).toBeUndefined();
    // Touch `a` so `b` becomes the least recently used bucket.
    expect(limiter.take("a")).toBeDefined();
    expect(limiter.take("c")).toBeUndefined();

    expect(limiter.size).toBe(2);
    expect(limiter.evictions).toBe(1);
    // `b` was evicted and starts fresh; `a` kept its spent budget.
    expect(limiter.take("a")).toBeDefined();
    expect(limiter.take("b")).toBeUndefined();
  });

  it("prunes idle fully-refilled buckets before spending evictions", () => {
    let now = 0;
    const limiter = new TokenBucketLimiter({ rpm: 60, burst: 1, maxBuckets: 2, now: () => now });
    expect(limiter.take("a")).toBeUndefined();
    expect(limiter.take("b")).toBeUndefined();
    // Both buckets refill completely: dropping either loses no state.
    now = 1_000;
    expect(limiter.take("c")).toBeUndefined();
    expect(limiter.size).toBe(2);
    expect(limiter.evictions).toBe(1);
    // The oldest idle bucket (`a`) was dropped; `b` and `c` keep their state.
    expect(limiter.take("b")).toBeUndefined();
    expect(limiter.take("c")).toBeDefined();
  });
});

describe("I-09 graceful shutdown enters drain mode before closing the server", () => {
  function drainStub(order: string[]): ShutdownDeps {
    return {
      log: { info: () => undefined, warn: () => undefined, error: () => undefined },
      events: {
        stop: async () => {
          order.push("events");
        },
      },
      sessions: {
        stop: () => {
          order.push("sessions");
        },
      },
      upstream: {
        stop: async () => {
          order.push("upstream.stop");
        },
        shutdown: async () => {
          order.push("upstream.shutdown");
        },
      },
      drain: {
        start: () => {
          order.push("drain.start");
          return { draining: true, since: 1 };
        },
      },
    };
  }

  it("starts draining before closing the HTTP server and keeps existing hooks", async () => {
    const order: string[] = [];
    const app = {
      close: async () => {
        order.push("close");
      },
    } as ShutdownApp;

    await shutdown(drainStub(order), app, 25);

    expect(order[0]).toBe("drain.start");
    expect(order).toEqual(["drain.start", "close", "events", "sessions", "upstream.shutdown"]);
  });

  it("keeps working without a drain dependency and drains the real context", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const deps: ShutdownDeps = {
      log: { info: () => undefined, warn: () => undefined, error: () => undefined },
      events: { stop: async () => undefined },
      sessions: { stop: () => undefined },
      upstream: { stop: async () => undefined },
      drain: ctx.drain,
    };
    try {
      await shutdown(deps, app, 25);
      expect(ctx.drain.draining).toBe(true);
    } finally {
      await app.close().catch(() => undefined);
    }
  });
});

describe("I-12 /health reads the upstream status once", () => {
  it("reports ready and source from the same snapshot", async () => {
    const ctx = createTestContext();
    let calls = 0;
    const snapshots: UpstreamStatus[] = [
      { ready: true, source: "env", url: "http://127.0.0.1:1" },
      { ready: false, source: "spawned", url: "http://127.0.0.1:2" },
    ];
    (ctx.upstream as unknown as { status: () => UpstreamStatus }).status = () => {
      const snapshot = snapshots[Math.min(calls, snapshots.length - 1)] ?? { ready: false };
      calls += 1;
      return snapshot;
    };
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "GET", url: "/health" });
      expect(response.statusCode).toBe(200);
      expect(calls).toBe(1);
      expect(response.json()).toMatchObject({ upstream: { ready: true, source: "env" } });
    } finally {
      await app.close();
    }
  });
});

describe("I-13 short dedicated credentials produce tier-only warnings", () => {
  it("reports short API, admin and metrics credentials without their values", () => {
    const warnings = shortCredentialWarnings({
      apiKeys: ["short-api", "a-sufficiently-long-api-key"],
      adminApiKeys: ["short-admin", "a-sufficiently-long-admin-key"],
      metricsToken: "short-metrics",
    });
    expect(warnings).toEqual([
      { tier: "api", length: "short-api".length },
      { tier: "admin", length: "short-admin".length },
      { tier: "metrics", length: "short-metrics".length },
    ]);
    const serialised = JSON.stringify(warnings);
    expect(serialised).not.toContain("short-api");
    expect(serialised).not.toContain("short-admin");
    expect(serialised).not.toContain("short-metrics");
  });

  it("skips the published default key and long or absent credentials", () => {
    expect(
      shortCredentialWarnings({
        apiKeys: ["sk-dummy-123"],
        adminApiKeys: ["sk-dummy-123", "a-sufficiently-long-admin-key"],
      }),
    ).toEqual([]);
  });

  it("is wired into the process entry point", async () => {
    const { readFileSync } = await import("node:fs");
    const source = readFileSync(new URL("../src/index.ts", import.meta.url), "utf8");
    expect(source).toContain("shortCredentialWarnings(config)");
  });
});
