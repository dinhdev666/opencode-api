/**
 * Security and HTTP-guard findings from `IMPROVEMENT_PROPOSALS.md`
 * (F-01 … F-05).
 *
 * F-01, F-02 and F-03 are only observable off the wire: an audit line, a hash
 * count and the object a timeout listener is attached to. Those cases therefore
 * spy on `node:crypto` or drive the exported helpers with request/reply doubles,
 * while F-01 still asserts the unchanged 429 response and F-04/F-05 go through
 * the real media resolver. No test logs or asserts on a credential.
 */
import { EventEmitter } from "node:events";
import type { FastifyReply, FastifyRequest } from "fastify";
import pino, { type DestinationStream } from "pino";
import { afterEach, describe, expect, it, vi } from "vitest";
import { isAdminAuthorized, isAuthorized } from "../src/auth.js";
import { loggerOptions, type Logger } from "../src/logger.js";
import type { Config } from "../src/config.js";
import { ApiError } from "../src/errors.js";
import { applyRequestTimeout } from "../src/http/timeout.js";
import { isPrivateHost, resolveAttachment, type MediaSource } from "../src/media/resolve.js";
import { buildServer } from "../src/server.js";
import { createTestContext, testConfig } from "./helpers/context.js";

/** A `node:crypto` spy recording digests and comparisons. */
const cryptoProbe = vi.hoisted(() => ({
  hashCalls: 0,
  compareCalls: [] as Array<{ left: number; right: number }>,
}));

vi.mock("node:crypto", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:crypto")>();
  return {
    ...actual,
    createHash: ((...args: Parameters<typeof actual.createHash>) => {
      cryptoProbe.hashCalls += 1;
      return actual.createHash(...args);
    }) as typeof actual.createHash,
    timingSafeEqual: (left: Buffer, right: Buffer): boolean => {
      cryptoProbe.compareCalls.push({ left: left.length, right: right.length });
      return actual.timingSafeEqual(left, right);
    },
  };
});

/** A pino logger whose lines are collected in memory. */
function collectingLogger(logLevel: Config["logLevel"]): { log: Logger; lines: string[] } {
  const lines: string[] = [];
  const destination = {
    write: (line: string) => {
      lines.push(line);
    },
  } as unknown as DestinationStream;
  // The configuration only feeds `loggerOptions`; a second context supplies the
  // app itself, exactly as `test/admin.test.ts` does for its audit-line case.
  const config = createTestContext({ config: { logLevel } }).config;
  const log: Logger = pino(loggerOptions(config), destination);
  return { log, lines };
}

afterEach(() => {
  vi.restoreAllMocks();
});

// ---------------------------------------------------------------------- F-01 ---

describe("F-01 a throttled authentication failure stays auditable at warn", () => {
  it("logs the 429 rejection too, without changing the wire response", async () => {
    const { log, lines } = collectingLogger("warn");
    const ctx = createTestContext();
    const app = await buildServer({ ...ctx, log });
    try {
      const attempts = [];
      for (let index = 0; index < 11; index += 1) {
        attempts.push(
          await app.inject({
            method: "GET",
            url: "/v1/models",
            headers: { authorization: "Bearer wrong-key" },
            remoteAddress: "203.0.113.7",
          }),
        );
      }

      // The 401 → 429 transition is unchanged: ten priced attempts, then the
      // per-address failed-auth bucket answers 429.
      expect(attempts.slice(0, 10).map((attempt) => attempt.statusCode)).toEqual(new Array<number>(10).fill(401));
      const throttled = attempts[10];
      if (throttled === undefined) throw new Error("expected a throttled attempt");
      expect(throttled.statusCode).toBe(429);
      expect(Number(throttled.headers["retry-after"])).toBeGreaterThanOrEqual(1);
      // The wire shape must stay byte-compatible with the pre-fix response.
      expect(throttled.json()).toMatchObject({
        error: { type: "rate_limit_error", code: "rate_limit_exceeded", param: null },
      });

      // Both rejection kinds are audit events at the default `info` level; the
      // throttled one used to be logged at `debug` and disappear at `warn`.
      const audit = lines.join("");
      const warned = lines.join("").trim().split("\n");
      expect(warned).toHaveLength(11);
      for (const line of warned) expect(line).toContain('"level":40');
      expect(audit.match(/authentication failed/g)).toHaveLength(10);
      expect(audit.match(/authentication throttled/g)).toHaveLength(1);
      // Neither the credential nor the transport header is ever logged.
      expect(audit).not.toContain("wrong-key");
      expect(audit).not.toContain("Bearer");
    } finally {
      await app.close();
    }
  });

  it("does not treat an ordinary rate-limit rejection as an authentication event", async () => {
    const { log, lines } = collectingLogger("warn");
    const ctx = createTestContext({ config: { rateLimitRpm: 1, rateLimitBurst: 1 } });
    const app = await buildServer({ ...ctx, log });
    try {
      const first = await app.inject({ method: "GET", url: "/v1/models", headers: { authorization: "Bearer test-key" } });
      expect(first.statusCode).toBe(200);
      const limited = await app.inject({ method: "GET", url: "/v1/models", headers: { authorization: "Bearer test-key" } });
      expect(limited.statusCode).toBe(429);
      expect(lines.join("")).not.toContain("authentication");
      expect(lines.join("")).not.toContain("test-key");
    } finally {
      await app.close();
    }
  });
});

// ---------------------------------------------------------------------- F-02 ---

describe("F-02 configured key digests are memoised and the presented value is hashed once", () => {
  it("hashes each configured key once per Config, not once per request", () => {
    const config = createTestContext().config;
    const keyed = { ...config, apiKeys: Object.freeze(["test-key", "alpha", "beta"]) } as Config;

    cryptoProbe.hashCalls = 0;
    cryptoProbe.compareCalls = [];
    expect(isAuthorized(keyed, "test-key")).toBe(true);
    // Three configured keys plus the presented value: the configured digests are
    // built once for this Config.
    expect(cryptoProbe.hashCalls).toBe(4);
    // `some()` would stop at the matching first key; every key is still compared.
    expect(cryptoProbe.compareCalls).toHaveLength(3);
    for (const call of cryptoProbe.compareCalls) {
      expect(call.left, "digests must stay fixed width").toBe(32);
      expect(call.right, "digests must stay fixed width").toBe(32);
    }

    cryptoProbe.hashCalls = 0;
    cryptoProbe.compareCalls = [];
    expect(isAuthorized(keyed, "not-a-key")).toBe(false);
    // Only the presented value is hashed on the request path; the N configured
    // digests came from the per-Config memo.
    expect(cryptoProbe.hashCalls).toBe(1);
    expect(cryptoProbe.compareCalls).toHaveLength(3);
  });

  it("memoises the admin key digests without short-circuiting", () => {
    const config = createTestContext().config;
    const keyed = {
      ...config,
      apiKeys: Object.freeze(["general-key"]),
      adminApiKeys: Object.freeze(["operator-key", "second-key"]),
    } as Config;

    cryptoProbe.hashCalls = 0;
    cryptoProbe.compareCalls = [];
    expect(isAdminAuthorized(keyed, "operator-key")).toBe(true);
    expect(cryptoProbe.hashCalls).toBe(3);
    expect(cryptoProbe.compareCalls).toHaveLength(2);

    cryptoProbe.hashCalls = 0;
    cryptoProbe.compareCalls = [];
    expect(isAdminAuthorized(keyed, "operator-key")).toBe(true);
    expect(cryptoProbe.hashCalls).toBe(1);
    expect(cryptoProbe.compareCalls).toHaveLength(2);
  });
});

// ---------------------------------------------------------------------- F-03 ---

interface TimeoutFixture {
  readonly socketEvents: EventEmitter & { setTimeout: (ms: number, callback: () => void) => void };
  readonly socketTimeouts: number[];
  readonly messageTimeouts: number[];
  readonly destroyed: () => number;
  readonly close: () => void;
}

/**
 * Apply the request bound to doubles that record where the timer landed.
 *
 * The message double deliberately records (instead of forwarding) a
 * `setTimeout` call, so the test can tell the message attachment from the socket
 * one — which is the whole defect: Node only forwards a socket `timeout` to the
 * message while the request body is incomplete.
 */
function applyTimeout(body: unknown, timeoutMs = 50): TimeoutFixture {
  const socketEvents = new EventEmitter() as TimeoutFixture["socketEvents"];
  const socketTimeouts: number[] = [];
  socketEvents.setTimeout = (ms, callback) => {
    socketTimeouts.push(ms);
    socketEvents.once("timeout", callback);
  };

  const messageTimeouts: number[] = [];
  let destroyed = 0;
  const raw = {
    complete: true,
    socket: socketEvents,
    setTimeout: (ms?: number) => {
      messageTimeouts.push(ms ?? 0);
    },
    destroy: () => {
      destroyed += 1;
    },
  };
  const replyEvents = new EventEmitter();
  const request = { raw, body } as unknown as FastifyRequest;
  const reply = { raw: replyEvents } as unknown as FastifyReply;

  applyRequestTimeout(request, reply, { upstreamRequestTimeoutMs: timeoutMs });

  return {
    socketEvents,
    socketTimeouts,
    messageTimeouts,
    destroyed: () => destroyed,
    close: () => replyEvents.emit("close"),
  };
}

describe("F-03 the buffered-request timeout is armed on the socket", () => {
  it("attaches the bound to the socket, so a buffered request is destroyed by it", () => {
    const fixture = applyTimeout({ stream: false });

    expect(fixture.socketTimeouts).toEqual([50]);
    // Pre-fix the call landed on the IncomingMessage, where a buffered request's
    // `timeout` event is never emitted, so the gateway's bound never fired.
    expect(fixture.messageTimeouts).toEqual([]);
    expect(fixture.socketEvents.listenerCount("timeout")).toBe(1);

    fixture.socketEvents.emit("timeout");
    expect(fixture.destroyed()).toBe(1);
  });

  it("drops the socket listener on close and leaves a streaming request unbounded", () => {
    const buffered = applyTimeout({ stream: false });
    buffered.close();
    expect(buffered.socketEvents.listenerCount("timeout")).toBe(0);

    const streamed = applyTimeout({ stream: true });
    expect(streamed.socketTimeouts).toEqual([]);
    // A streaming response keeps the documented "no bound" behaviour.
    expect(streamed.messageTimeouts).toEqual([0]);
    expect(streamed.socketEvents.listenerCount("timeout")).toBe(0);
  });
});

// ---------------------------------------------------------------------- F-04 ---

async function mediaFailure(source: MediaSource, config: Config): Promise<ApiError> {
  try {
    await resolveAttachment(source, config);
  } catch (error) {
    expect(error).toBeInstanceOf(ApiError);
    return error as ApiError;
  }
  throw new Error("expected the attachment to be rejected");
}

describe("F-04 an oversized non-base64 data URI is refused before decoding", () => {
  it("rejects on the encoded length, before decodeURIComponent can allocate", async () => {
    const limit = 64;
    const config = testConfig({ maxAttachmentBytes: limit });
    // `%ZZ` is not a valid escape. Pre-fix this oversized payload reached
    // `decodeURIComponent()`, which threw and reported `invalid_attachment`; the
    // encoded-length guard refuses it as too large without decoding a byte.
    const payload = `%ZZ${"a".repeat(limit * 3 + 6)}`;
    expect(payload.length).toBeGreaterThan(limit * 3 + 8);

    const error = await mediaFailure({ dataUri: `data:text/plain,${payload}` }, config);
    expect(error.status).toBe(400);
    expect(error.code).toBe("attachment_too_large");
    // The same shape the base64 branch reports for an oversized payload.
    expect(error.message).toContain(`${limit}-byte limit`);
    expect(error.message).not.toContain("percent-encoding");
  });

  it("keeps the post-decode budget as the authoritative check", async () => {
    const config = testConfig({ maxAttachmentBytes: 16 });
    // 48 characters decode to 48 bytes: inside the 3L + 8 encoded bound, so only
    // the decoded-byte check can refuse it.
    const error = await mediaFailure({ dataUri: `data:text/plain,${"a".repeat(48)}` }, config);
    expect(error.status).toBe(400);
    expect(error.code).toBe("attachment_too_large");
  });

  it("still decodes a non-base64 data URI that fits", async () => {
    const config = testConfig({ maxAttachmentBytes: 64 });
    const attachment = await resolveAttachment({ dataUri: "data:text/plain,%41%42%43" }, config);
    expect(attachment.data).toBe(Buffer.from("ABC").toString("base64"));
    expect(attachment.size).toBe(3);
  });
});

// ---------------------------------------------------------------------- F-05 ---

describe("F-05 the IPv4-translated (SIIT) form is classified through its last 32 bits", () => {
  it("treats the RFC 2765 prefix as private and keeps public spellings public", () => {
    for (const host of [
      "::ffff:0:169.254.169.254",
      "::ffff:0:a9fe:a9fe",
      "0:0:0:0:ffff:0:a9fe:a9fe",
      "::ffff:0:127.0.0.1",
      "::ffff:0:10.0.0.1",
    ]) {
      expect(isPrivateHost(host), `${host} must be private`).toBe(true);
    }

    for (const host of [
      "2001:db8::1",
      "2001:0db8:0:0:0:0:0:1",
      "::ffff:8.8.8.8",
      "::ffff:0:808:808",
      "::ffff:0:8.8.8.8",
      "2606:4700:4700::1111",
    ]) {
      expect(isPrivateHost(host), `${host} must stay public`).toBe(false);
    }
  });
});