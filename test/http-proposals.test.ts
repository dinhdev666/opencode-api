/**
 * HTTP, auth and configuration findings from `IMPROVEMENT_PROPOSALS.md`
 * (H1-H11, D1-D3).
 *
 * Every test drives the real Fastify app through `buildServer(ctx)` and
 * `app.inject()`; no socket is ever bound. The configuration cases resolve a
 * fresh `Config` from the environment, and the two cases that observe internal
 * call counts (`H4`, `H10`) use a counting request double or the `node:crypto`
 * spy, because the property under test is not visible on the wire.
 */
import { readFileSync } from "node:fs";
import { EventEmitter } from "node:events";
import os from "node:os";
import type { FastifyReply, FastifyRequest } from "fastify";
import { afterEach, describe, expect, it, vi } from "vitest";
import { extractApiKey, isAuthorized, requestPath } from "../src/auth.js";
import { loadConfig, resetConfigCache, type Config } from "../src/config.js";
import { chargeFailedAuth, createRateLimiters } from "../src/http/rateLimit.js";
import { SseWriter } from "../src/http/sse.js";
import { appendVary, buildServer } from "../src/server.js";
import { createTestContext } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };

/** A `node:crypto` spy recording every `timingSafeEqual` call. */
const cryptoProbe = vi.hoisted(() => ({ calls: [] as Array<{ left: number; right: number }> }));

vi.mock("node:crypto", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:crypto")>();
  return {
    ...actual,
    timingSafeEqual: (left: Buffer, right: Buffer): boolean => {
      cryptoProbe.calls.push({ left: left.length, right: right.length });
      return actual.timingSafeEqual(left, right);
    },
  };
});

/** Variables a test changed, with their original value, restored after each test. */
const savedEnv = new Map<string, string | undefined>();

function setEnv(name: string, value: string | undefined): void {
  if (!savedEnv.has(name)) savedEnv.set(name, process.env[name]);
  if (value === undefined) delete process.env[name];
  else process.env[name] = value;
  resetConfigCache();
}

/** Resolve a configuration without memoising it, so no test can poison the cache. */
function resolve(overrides: Partial<Config> = {}): Config {
  return loadConfig({
    dataDir: os.tmpdir(),
    workdir: os.tmpdir(),
    metricsEnabled: false,
    ...overrides,
  } as Partial<Config>);
}

function read(relativePath: string): string {
  return readFileSync(new URL(relativePath, import.meta.url), "utf8");
}

afterEach(() => {
  for (const [name, value] of savedEnv) {
    if (value === undefined) delete process.env[name];
    else process.env[name] = value;
  }
  savedEnv.clear();
  resetConfigCache();
  vi.restoreAllMocks();
});

// ---------------------------------------------------------------------- H1 ---

describe("H1 /metrics is charged to its own anonymous bucket", () => {
  it("throttles an anonymous scrape loop but keeps the liveness probes exempt", async () => {
    const ctx = createTestContext({
      config: { metricsEnabled: true, metricsPublic: true, rateLimitRpm: 1, rateLimitBurst: 1 },
    });
    const app = await buildServer(ctx);
    try {
      // The anonymous bucket is the documented 60 rpm / burst 10 one, independent
      // of the (drained) per-key limiter, so the eleventh scrape is over budget.
      let throttled: { statusCode: number; json(): unknown } | undefined;
      for (let index = 0; index < 15 && throttled === undefined; index += 1) {
        const response = await app.inject({ method: "GET", url: "/metrics" });
        if (response.statusCode === 429) throttled = response;
        else expect(response.statusCode, `scrape ${index + 1}`).toBe(200);
      }

      if (throttled === undefined) throw new Error("expected an anonymous scrape to be throttled");
      expect((throttled.json() as { error: { type: string } }).error.type).toBe("rate_limit_error");

      for (const url of ["/", "/health", "/healthz"]) {
        const probe = await app.inject({ method: "GET", url });
        expect(probe.statusCode, `${url} must stay exempt`).toBe(200);
      }
    } finally {
      await app.close();
    }
  });
});

// ---------------------------------------------------------------------- H2 ---

describe("H2 the failed-auth limiter keeps a per-address bucket and adds a global ceiling", () => {
  it("does not let one address spend everyone else's budget", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      for (let index = 0; index < 10; index += 1) {
        const attempt = await app.inject({
          method: "GET",
          url: "/v1/models",
          headers: { authorization: "Bearer wrong-key" },
          remoteAddress: "198.51.100.10",
        });
        expect(attempt.statusCode, `attempt ${index}`).toBe(401);
      }

      const exhausted = await app.inject({
        method: "GET",
        url: "/v1/models",
        headers: { authorization: "Bearer wrong-key" },
        remoteAddress: "198.51.100.10",
      });
      expect(exhausted.statusCode).toBe(429);

      // Another address still gets its own budget: a single host cannot lock out
      // the deployment, which is what a lone shared bucket would do.
      const fresh = await app.inject({
        method: "GET",
        url: "/v1/models",
        headers: { authorization: "Bearer wrong-key" },
        remoteAddress: "198.51.100.20",
      });
      expect(fresh.statusCode).toBe(401);
    } finally {
      await app.close();
    }
  });

  it("bounds aggregate failed-auth work across every address", () => {
    const limiters = createRateLimiters(createTestContext().config);
    const attempt = (address: string): (() => void) => () => chargeFailedAuth(limiters, {
      ip: address,
    } as unknown as FastifyRequest);

    // Every attempt comes from a fresh address, so the per-address bucket never
    // rejects: only the global ceiling can. The ceiling refills while the loop
    // runs, so the bound is `burst` plus a margin rather than exactly `burst`.
    let rejection: string | undefined;
    for (let index = 0; index < limiters.authGlobal.burst + 50; index += 1) {
      const address = `198.51.${Math.floor(index / 250)}.${index % 250}`;
      try {
        attempt(address)();
      } catch (error) {
        rejection = error instanceof Error ? error.message : String(error);
        break;
      }
    }

    expect(rejection, "the global ceiling never rejected an attempt").toMatch(/across all addresses/);
  });
});

// ---------------------------------------------------------------------- H3 ---

describe("H3 extractApiKey accepts only the documented Basic form", () => {
  it("rejects a password, a colon-less value and an empty username", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const basic = (value: string): { authorization: string } => ({
      authorization: `Basic ${Buffer.from(value, "utf8").toString("base64")}`,
    });
    try {
      const accepted = await app.inject({ method: "GET", url: "/v1/models", headers: basic("test-key:") });
      expect(accepted.statusCode).toBe(200);

      for (const value of ["test-key", ":test-key", "test-key:password", "user:pass"]) {
        const rejected = await app.inject({ method: "GET", url: "/v1/models", headers: basic(value) });
        expect(rejected.statusCode, `base64(${value})`).toBe(401);
      }
    } finally {
      await app.close();
    }
  });
});

// ---------------------------------------------------------------------- H4 ---

describe("H4 key comparison uses fixed-width digests and no short-circuit", () => {
  it("hashes every configured key and compares 32-byte digests", () => {
    const config = createTestContext().config;
    const keyed = { ...config, apiKeys: Object.freeze(["test-key", "alpha", "beta"]) } as Config;

    cryptoProbe.calls.length = 0;
    expect(isAuthorized(keyed, "test-key")).toBe(true);
    // The matching key is first: `Array.prototype.some` would stop here.
    expect(cryptoProbe.calls).toHaveLength(3);
    for (const call of cryptoProbe.calls) {
      expect(call.left, "digests must be fixed width").toBe(32);
      expect(call.right, "digests must be fixed width").toBe(32);
    }

    cryptoProbe.calls.length = 0;
    expect(isAuthorized(keyed, "nope")).toBe(false);
    expect(cryptoProbe.calls).toHaveLength(3);
  });
});

// ---------------------------------------------------------------------- H5 ---

describe("H5 OPENCODE_TRUST_PROXY rejects a /0 prefix", () => {
  it("warns and falls back to false instead of trusting every peer", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);

    for (const value of ["10.0.0.0/0", "0.0.0.0/0", "::/0"]) {
      warn.mockClear();
      setEnv("OPENCODE_TRUST_PROXY", value);
      expect(resolve().trustProxy, value).toBe(false);
      expect(warn, value).toHaveBeenCalledTimes(1);
      expect(String(warn.mock.calls[0]?.[0]), value).toContain("OPENCODE_TRUST_PROXY");
    }

    // A real prefix still compiles.
    warn.mockClear();
    setEnv("OPENCODE_TRUST_PROXY", "10.0.0.0/8");
    expect(resolve().trustProxy).toEqual(["10.0.0.0/8"]);
    expect(warn).not.toHaveBeenCalled();
  });
});

// ---------------------------------------------------------------------- H6 ---

describe("H6 invalid booleans and reasoning defaults warn", () => {
  it("names the variable for an unrecognised boolean", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    setEnv("OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS", "fals");

    expect(resolve().toolBridgeDenyNativeTools).toBe(true);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(String(warn.mock.calls[0]?.[0])).toContain("OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS");
  });

  it("names the variable for an unrecognised reasoning default", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    setEnv("OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS", undefined);
    setEnv("OPENCODE_REASONING_DEFAULT", "alway");

    expect(resolve().reasoningDefault).toBe("on-request");
    expect(warn).toHaveBeenCalledTimes(1);
    expect(String(warn.mock.calls[0]?.[0])).toContain("OPENCODE_REASONING_DEFAULT");
  });

  it("stays quiet for a valid value", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    setEnv("OPENCODE_REASONING_DEFAULT", undefined);
    setEnv("OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS", "off");

    expect(resolve().toolBridgeDenyNativeTools).toBe(false);
    expect(warn).not.toHaveBeenCalled();
  });
});

// ---------------------------------------------------------------------- H7 ---

describe("H7 OPENCODE_LOG_LEVEL is validated", () => {
  it("falls back to info with a warning for an unknown level", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    setEnv("OPENCODE_LOG_LEVEL", "verbose");

    expect(resolve().logLevel).toBe("info");
    expect(warn).toHaveBeenCalledTimes(1);
    expect(String(warn.mock.calls[0]?.[0])).toContain("OPENCODE_LOG_LEVEL");
  });

  it("accepts every documented pino level, case-insensitively", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    for (const level of ["trace", "debug", "info", "warn", "error", "fatal"]) {
      setEnv("OPENCODE_LOG_LEVEL", level.toUpperCase());
      expect(resolve().logLevel, level).toBe(level);
    }
    expect(warn).not.toHaveBeenCalled();
  });
});

// ---------------------------------------------------------------------- H8 ---

describe("H8 isAnthropicSurface compares the path exactly", () => {
  it("answers an unmatched /v1/messagesfoo with the OpenAI error shape", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "POST", url: "/v1/messagesfoo", headers: AUTH });
      expect(response.statusCode).toBe(404);

      const body = response.json() as { type?: string; error?: { type?: string; code?: string } };
      expect(body.type, "the Anthropic envelope has a top-level type").toBeUndefined();
      expect(body.error?.code).toBe("not_found_error");
    } finally {
      await app.close();
    }
  });

  it("keeps the Anthropic envelope on the real surface", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "POST", url: "/v1/messages/count_tokens", headers: AUTH });
      expect(response.statusCode).not.toBe(404);
    } finally {
      await app.close();
    }
  });
});

// ---------------------------------------------------------------------- H9 ---

describe("H9 the CORS hook appends to an existing vary header", () => {
  it("unions the existing value with origin", () => {
    expect(appendVary(undefined, "origin")).toBe("origin");
    expect(appendVary("accept-encoding", "origin")).toBe("accept-encoding, origin");
    expect(appendVary("Accept-Encoding, origin", "origin")).toBe("Accept-Encoding, origin");
    expect(appendVary(["accept-encoding", "origin"], "origin")).toBe("accept-encoding, origin");
  });

  it("still sets vary on a cross-origin response", async () => {
    const ctx = createTestContext({ config: { corsOrigins: ["*"] } });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({ method: "GET", url: "/health", headers: { origin: "https://app.example" } });
      expect(response.headers["vary"]).toBe("origin");
    } finally {
      await app.close();
    }
  });
});

// --------------------------------------------------------------------- H10 ---

describe("H10 the path and the presented key are memoised per request", () => {
  it("reads the url and the authorization header once each", () => {
    const reads = { url: 0, authorization: 0 };
    const request = {
      get url(): string {
        reads.url += 1;
        return "/v1/models?refresh=1";
      },
      get headers(): Record<string, string> {
        return {
          get authorization(): string {
            reads.authorization += 1;
            return "Bearer test-key";
          },
        };
      },
    } as unknown as FastifyRequest;

    expect(requestPath(request)).toBe("/v1/models");
    expect(extractApiKey(request)).toBe("test-key");
    expect(requestPath(request)).toBe("/v1/models");
    expect(extractApiKey(request)).toBe("test-key");

    expect(reads.url).toBe(1);
    expect(reads.authorization).toBe(1);
  });
});

// --------------------------------------------------------------------- H11 ---

describe("H11 the error handler has no identity no-op", () => {
  it("uses apiError.status directly", () => {
    const source = read("../src/server.ts");
    expect(source).not.toContain("apiError.status === 499");
    expect(source).toContain("reply.status(apiError.status)");
  });
});

// ------------------------------------------------------------------ D1-D3 ---

describe("D1-D3 the documentation matches the code", () => {
  it("names the wire type of the 499 row", () => {
    const row = read("../docs/API.md")
      .split(/\r?\n/)
      .find((line) => line.startsWith("| `499`"));
    expect(row, "docs/API.md has no 499 row").toBeDefined();
    expect(row).toContain("`api_error`");
    expect(row).toContain("`timeout_error`");
  });

  it("ships a deny-first permission example", () => {
    const line = read("../.env.example")
      .split(/\r?\n/)
      .find((entry) => entry.includes("OPENCODE_AGENT_PERMISSIONS="));
    expect(line, ".env.example has no OPENCODE_AGENT_PERMISSIONS example").toBeDefined();
    expect(line).not.toContain('"effect":"allow"');
    expect(line).toContain('"effect":"deny"');
  });

  it("documents a warning for booleans, integers, the reasoning default and the log level", () => {
    const documentation = read("../docs/CONFIGURATION.md");
    for (const pattern of [
      /Boolean values accept[\s\S]{0,400}?warning/,
      /Integer values must be[\s\S]{0,400}?warning/,
      /OPENCODE_REASONING_DEFAULT` and `OPENCODE_LOG_LEVEL`[\s\S]{0,400}?warning/,
    ]) {
      expect(documentation, String(pattern)).toMatch(pattern);
    }
  });
});
// --------------------------------------------------------------------- P3b ---

/** Minimal `ServerResponse` double: records every frame the writer emits. */
class RecordingRaw extends EventEmitter {
  readonly written: string[] = [];
  ended = false;

  write(chunk: string): boolean {
    this.written.push(chunk);
    return true;
  }

  writeHead(..._args: unknown[]): void {
    /* no-op */
  }

  flushHeaders(): void {
    /* no-op */
  }

  end(): void {
    this.ended = true;
  }

  destroy(): void {
    /* no-op */
  }
}

/** Frames emitted by one `send()` call on a fresh writer. */
function framesFrom(data: string | object, event?: string): string[] {
  const raw = new RecordingRaw();
  const reply = {
    raw,
    getHeaders: () => ({}),
    hijack: () => undefined,
  } as unknown as FastifyReply;
  const writer = new SseWriter(reply, { heartbeatMs: 0 });
  writer.open();
  writer.send(data, event);
  writer.close();
  return raw.written;
}

describe("P3b: SseWriter.send() cannot be used to inject SSE framing", () => {
  it("contains a throwing onClose hook instead of turning it into an uncaught exception", () => {
    // `onClose` runs from the socket's `close`/`error` listeners and from the
    // drain-deadline timer, so a throw lands in a `node:http` emitter or a
    // `Timeout` callback — an `uncaughtException` the entry point answers with
    // `process.exit(1)`. One slow reader plus one throwing observer used to take
    // the whole gateway (and every other in-flight turn) down with it.
    const raw = new RecordingRaw();
    const reply = {
      raw,
      getHeaders: () => ({}),
      hijack: () => undefined,
    } as unknown as FastifyReply;
    const writer = new SseWriter(reply, {
      heartbeatMs: 0,
      onClose: () => {
        throw new Error("observer exploded");
      },
    });
    writer.open();

    // Simulate the socket dying: the listener must not rethrow.
    expect(() => raw.emit("close")).not.toThrow();
    expect(writer.closed).toBe(true);
    expect(writer.closedSignal.aborted).toBe(true);
  });

  it("splits a lone CR into its own data line", () => {
    // SSE ends a line at a lone CR as well as at LF: emitting it verbatim let a
    // payload open a field of its own inside the frame.
    expect(framesFrom("a\rb")).toEqual(["data: a\ndata: b\n\n"]);
  });

  it("normalises CRLF into two data lines without emitting a bare CR", () => {
    const frames = framesFrom("a\r\nb");
    expect(frames).toEqual(["data: a\ndata: b\n\n"]);
    expect(frames.join("")).not.toContain("\r\n");
  });

  it("keeps a line terminator in the event name inside the event field", () => {
    // An `event` value with a newline used to end the `event:` line and inject a
    // `data:` frame the client would parse as a second event.
    const frames = framesFrom("payload", "message\r\ndata: injected");
    const frame = frames.join("");
    expect(frame.split("\n").filter((line) => line.startsWith("event:"))).toHaveLength(1);
    expect(frame).not.toContain("\r");
    expect(frame).toContain("event: message  data: injected\n");
    expect(frame).toContain("data: payload\n");
  });

  it("keeps a normal multi-line data payload frame-identical to before", () => {
    // The documented contract: a payload split on `\n` becomes one `data:` line
    // per line, and an object payload is JSON-serialised on a single line.
    expect(framesFrom("first\nsecond\nthird", "message")).toEqual([
      "event: message\ndata: first\ndata: second\ndata: third\n\n",
    ]);
    expect(framesFrom({ ok: true })).toEqual(['data: {"ok":true}\n\n']);
    expect(framesFrom("", "message")).toEqual(["event: message\ndata: \n\n"]);
  });
});

// ---------------------------------------------------------------------- S-04 ---

describe("framework error rendering and CORS headers", () => {
  it("answers a framework 4xx with a stable message but keeps its code", async () => {
    const app = await buildServer(createTestContext());
    try {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "content-type": "application/json" },
        payload: "{",
      });

      expect(response.statusCode).toBe(400);
      const body = response.json() as { error: { code: string; message: string } };
      // The parser code stays branchable; the parser's own message (which quotes
      // request internals and is not part of the error contract) does not.
      expect(body.error.code).toBe("FST_ERR_CTP_INVALID_JSON_BODY");
      expect(body.error.message).toBe("The request could not be processed.");
    } finally {
      await app.close();
    }
  });

  it("lets a browser send the x-request-id it documents as the correlation id", async () => {
    const ctx = createTestContext({ config: { corsOrigins: ["https://example.test"] } });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({
        method: "OPTIONS",
        url: "/v1/chat/completions",
        headers: {
          origin: "https://example.test",
          "access-control-request-method": "POST",
          "access-control-request-headers": "x-request-id, authorization",
        },
      });

      expect(response.statusCode).toBe(204);
      expect(String(response.headers["access-control-allow-headers"])).toContain("x-request-id");
    } finally {
      await app.close();
    }
  });
});
