import { readFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import type { FastifyReply } from "fastify";
import pino, { type DestinationStream } from "pino";
import { afterEach, describe, expect, it, vi } from "vitest";
import { isAuthorized } from "../src/auth.js";
import { DEFAULT_API_KEY, loadConfig, resetConfigCache, type Config } from "../src/config.js";
import { DEFAULT_DRAIN_MS } from "../src/http/shutdown.js";
import { createRateLimiters } from "../src/http/rateLimit.js";
import type { SseWriterOptions } from "../src/http/sse.js";
import { loggerOptions } from "../src/logger.js";
import { buildServer } from "../src/server.js";
import { defaultApiKeyNote, isLoopbackHost, privateMediaUrlWarning } from "../src/startup.js";
import { EMPTY_USAGE, type CompletionEvent } from "../src/types/internal.js";
import { createTestContext } from "./helpers/context.js";

/**
 * The SSE tuning variables are only real if the adapters hand them to
 * `SseWriter`. This probe wraps the real class — every other behaviour is
 * untouched — and records the options each streaming surface constructs it with,
 * so the wiring at the four call sites is asserted instead of the parsed value.
 */
const sseProbe = vi.hoisted(() => ({
  writers: [] as Array<{ heartbeatMs?: number; drainTimeoutMs?: number }>,
  opened: 0,
}));

vi.mock("../src/http/sse.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/http/sse.js")>();
  class ProbeSseWriter extends actual.SseWriter {
    constructor(reply: FastifyReply, options: SseWriterOptions = {}) {
      sseProbe.writers.push({ heartbeatMs: options.heartbeatMs, drainTimeoutMs: options.drainTimeoutMs });
      super(reply, options);
    }

    override open(): void {
      super.open();
      sseProbe.opened += 1;
    }
  }
  return { ...actual, SseWriter: ProbeSseWriter };
});

const KEY_VARS = ["OPENCODE_API_KEYS", "OPENCODE_API_KEY"] as const;

/** Variables a test changed, with their original value, restored after each test. */
const savedEnv = new Map<string, string | undefined>();

function setEnv(name: string, value: string | undefined): void {
  if (!savedEnv.has(name)) savedEnv.set(name, process.env[name]);
  if (value === undefined) delete process.env[name];
  else process.env[name] = value;
  resetConfigCache();
}

function clearKeyEnv(): void {
  for (const name of KEY_VARS) delete process.env[name];
  resetConfigCache();
}

/** Build a config without touching the developer's real OpenCode installation. */
function config(overrides: Partial<Config> = {}): Config {
  return loadConfig({
    dataDir: os.tmpdir(),
    workdir: os.tmpdir(),
    logLevel: "silent",
    metricsEnabled: false,
    ...overrides,
  } as Partial<Config>);
}

afterEach(() => {
  for (const [name, value] of savedEnv) {
    if (value === undefined) delete process.env[name];
    else process.env[name] = value;
  }
  savedEnv.clear();
  vi.restoreAllMocks();
  clearKeyEnv();
});

describe("default API key", () => {
  it("is sk-dummy-123 when nothing is configured", () => {
    clearKeyEnv();
    const resolved = config();
    expect(DEFAULT_API_KEY).toBe("sk-dummy-123");
    expect(resolved.apiKeys).toEqual([DEFAULT_API_KEY]);
    expect(resolved.usingDefaultApiKey).toBe(true);
  });

  it("authorises the default key and rejects anything else", () => {
    clearKeyEnv();
    const resolved = config();
    expect(isAuthorized(resolved, "sk-dummy-123")).toBe(true);
    expect(isAuthorized(resolved, "sk-dummy-124")).toBe(false);
    expect(isAuthorized(resolved, undefined)).toBe(false);
  });

  it("is replaced by OPENCODE_API_KEYS, including the single-key alias", () => {
    clearKeyEnv();
    process.env["OPENCODE_API_KEYS"] = "alpha, beta";
    process.env["OPENCODE_API_KEY"] = "gamma";
    const resolved = config();
    expect(resolved.apiKeys).toEqual(["alpha", "beta", "gamma"]);
    expect(resolved.usingDefaultApiKey).toBe(false);
    expect(isAuthorized(resolved, "sk-dummy-123")).toBe(false);
    expect(isAuthorized(resolved, "beta")).toBe(true);
  });

  it("still honours OPENCODE_ALLOW_NO_AUTH", () => {
    clearKeyEnv();
    const resolved = config({ allowNoAuth: true });
    expect(isAuthorized(resolved, undefined)).toBe(true);
  });

  it("rejects every caller when no-auth is off and no key can be presented", () => {
    clearKeyEnv();
    const resolved = config({ apiKeys: [], allowNoAuth: false });
    expect(isAuthorized(resolved, undefined)).toBe(false);
    expect(isAuthorized(resolved, "anything")).toBe(false);
  });

  it("is accepted end-to-end by a running gateway", async () => {
    const ctx = createTestContext({
      config: { apiKeys: [DEFAULT_API_KEY], usingDefaultApiKey: true },
    });
    const app = await buildServer(ctx);

    const accepted = await app.inject({
      method: "GET",
      url: "/v1/models",
      headers: { authorization: `Bearer ${DEFAULT_API_KEY}` },
    });
    expect(accepted.statusCode).toBe(200);

    const rejected = await app.inject({
      method: "GET",
      url: "/v1/models",
      headers: { authorization: "Bearer not-the-key" },
    });
    expect(rejected.statusCode).toBe(401);

    await app.close();
  });
});

describe("integer parsing", () => {
  it("falls back to the default for a value that is not a whole integer", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    setEnv("OPENCODE_REQUEST_TIMEOUT_MS", "10m");
    expect(config().upstreamRequestTimeoutMs).toBe(600_000);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(String(warn.mock.calls[0]?.[0])).toContain("OPENCODE_REQUEST_TIMEOUT_MS");
  });

  it("does not read a numeric prefix out of a hexadecimal-looking value", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    setEnv("OPENCODE_START_TIMEOUT_MS", "0x1000");
    expect(config().upstreamStartTimeoutMs).toBe(30_000);
    expect(warn).toHaveBeenCalledTimes(1);
  });

  it("accepts a whole integer", () => {
    setEnv("OPENCODE_SESSION_MAX", "25");
    expect(config().sessionMaxEntries).toBe(25);
  });

  it("still treats an empty value as unset", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    setEnv("OPENCODE_REQUEST_TIMEOUT_MS", "");
    expect(config().upstreamRequestTimeoutMs).toBe(600_000);
    expect(warn).not.toHaveBeenCalled();
  });
});

describe("OPENCODE_AGENT_PERMISSIONS", () => {
  it("refuses to start when the JSON is not an array", () => {
    setEnv("OPENCODE_AGENT_PERMISSIONS", '{"action":"*"}');
    expect(() => config()).toThrow(/OPENCODE_AGENT_PERMISSIONS/);
  });

  it("refuses to start when a rule is not an object", () => {
    setEnv("OPENCODE_AGENT_PERMISSIONS", '["bash"]');
    expect(() => config()).toThrow(/OPENCODE_AGENT_PERMISSIONS\[0\]/);
  });

  it("defaults a missing effect to ask, never allow", () => {
    setEnv("OPENCODE_AGENT_PERMISSIONS", '[{"action":"bash","resource":"*"}]');
    expect(config().agentPermissions).toEqual([{ action: "bash", resource: "*", effect: "ask" }]);
  });

  it("keeps explicit rules", () => {
    setEnv("OPENCODE_AGENT_PERMISSIONS", '[{"action":"webfetch","resource":"*","effect":"deny"}]');
    expect(config().agentPermissions).toEqual([{ action: "webfetch", resource: "*", effect: "deny" }]);
  });

  it("keeps an explicitly empty ruleset empty instead of treating it as unset", () => {
    setEnv("OPENCODE_AGENT_PERMISSIONS", "[]");
    expect(config().agentPermissions).toEqual([]);
  });

  it("rejects an unknown permission effect, naming the rule index", () => {
    // Only the *shape* used to be validated, so a typo was forwarded verbatim to
    // the upstream session — and these rules are what keep a bridged session
    // from reaching bash/web tools.
    setEnv("OPENCODE_AGENT_PERMISSIONS", '[{"action":"bash","resource":"*","effect":"dney"}]');
    expect(() => config()).toThrow(/OPENCODE_AGENT_PERMISSIONS\[0\]\.effect/);
  });

  it("does not echo the rejected effect", () => {
    setEnv("OPENCODE_AGENT_PERMISSIONS", '[{"action":"bash","resource":"*","effect":"dney"}]');
    let thrown: Error | undefined;
    try {
      config();
    } catch (error) {
      thrown = error as Error;
    }
    expect(thrown?.message).toMatch(/OPENCODE_AGENT_PERMISSIONS/);
    expect(thrown?.message).not.toContain("dney");
  });

  it("names the offending index when a later rule carries the typo", () => {
    setEnv(
      "OPENCODE_AGENT_PERMISSIONS",
      '[{"action":"a","resource":"*","effect":"deny"},{"action":"b","resource":"*","effect":"maybe"}]',
    );
    expect(() => config()).toThrow(/OPENCODE_AGENT_PERMISSIONS\[1\]\.effect/);
  });

  it("accepts the three documented effects case-insensitively and normalises them", () => {
    setEnv(
      "OPENCODE_AGENT_PERMISSIONS",
      '[{"action":"a","resource":"*","effect":"ALLOW"},{"action":"b","resource":"*","effect":"Ask"},' +
        '{"action":"c","resource":"*","effect":"deny"}]',
    );
    expect(config().agentPermissions).toEqual([
      { action: "a", resource: "*", effect: "allow" },
      { action: "b", resource: "*", effect: "ask" },
      { action: "c", resource: "*", effect: "deny" },
    ]);
  });
});

describe("OPENCODE_MODEL_ALIASES", () => {
  it("refuses to start when the JSON is not an object", () => {
    setEnv("OPENCODE_MODEL_ALIASES", "[]");
    expect(() => config()).toThrow(/OPENCODE_MODEL_ALIASES/);
  });

  it("refuses to start when an alias is not a string", () => {
    setEnv("OPENCODE_MODEL_ALIASES", '{"gpt-4o":42}');
    expect(() => config()).toThrow(/OPENCODE_MODEL_ALIASES/);
  });

  it("parses a valid alias map", () => {
    setEnv("OPENCODE_MODEL_ALIASES", '{"gpt-4o":"opencode/big-pickle"}');
    expect(config().modelAliases).toEqual({ "gpt-4o": "opencode/big-pickle" });
  });

  it("keeps an explicitly empty alias map empty instead of treating it as unset", () => {
    setEnv("OPENCODE_MODEL_ALIASES", "{}");
    expect(config().modelAliases).toEqual({});
  });
});

describe("OPENCODE_ALLOWED_MODELS", () => {
  it("is empty by default, so every model is served", () => {
    setEnv("OPENCODE_ALLOWED_MODELS", undefined);
    expect(config().allowedModels).toEqual([]);
  });

  it("parses a comma-separated list of model ids and aliases", () => {
    setEnv("OPENCODE_ALLOWED_MODELS", " opencode/big-pickle , gpt-4o ,");
    expect(config().allowedModels).toEqual(["opencode/big-pickle", "gpt-4o"]);
  });

  it("treats an empty value as unset, like every other list variable", () => {
    setEnv("OPENCODE_ALLOWED_MODELS", "");
    expect(config().allowedModels).toEqual([]);
  });
});

describe("explicitly empty key configuration", () => {
  it("refuses to start instead of installing the published default key", () => {
    setEnv("OPENCODE_API_KEYS", " , ");
    expect(() => config()).toThrow(/no usable key/);
  });

  it("is true when the published key is listed explicitly, as .env.example ships it", () => {
    clearKeyEnv();
    process.env["OPENCODE_API_KEYS"] = DEFAULT_API_KEY;
    const resolved = config();
    expect(resolved.apiKeys).toEqual([DEFAULT_API_KEY]);
    expect(resolved.usingDefaultApiKey).toBe(true);
  });

  it("is true when the published key is listed next to a real secret", () => {
    clearKeyEnv();
    process.env["OPENCODE_API_KEYS"] = `${DEFAULT_API_KEY},a-real-secret`;
    const resolved = config();
    expect(resolved.apiKeys).toEqual([DEFAULT_API_KEY, "a-real-secret"]);
    expect(resolved.usingDefaultApiKey).toBe(true);
  });

  it("is false when only other keys are configured", () => {
    clearKeyEnv();
    process.env["OPENCODE_API_KEYS"] = "alpha,beta,gamma";
    const resolved = config();
    expect(resolved.usingDefaultApiKey).toBe(false);
    expect(resolved.apiKeys).not.toContain(DEFAULT_API_KEY);
  });

  it("produces a startup note that names the published key and the remedy", () => {
    const note = defaultApiKeyNote(path.join(os.tmpdir(), "opencode-api"));
    expect(note).toContain(DEFAULT_API_KEY);
    expect(note).toContain("OPENCODE_ALLOW_NO_AUTH");
    expect(note).not.toContain("because OPENCODE_API_KEYS is not set");
  });

  it("still uses the default key when the variable is unset", () => {
    setEnv("OPENCODE_API_KEYS", "");
    setEnv("OPENCODE_API_KEY", undefined);
    const resolved = config();
    expect(resolved.apiKeys).toEqual([DEFAULT_API_KEY]);
    expect(resolved.usingDefaultApiKey).toBe(true);
  });
});

describe("OPENCODE_SERVER_URL", () => {
  it("accepts a credential-free URL and passes it through unchanged", () => {
    setEnv("OPENCODE_SERVER_URL", "http://10.0.0.5:20124");
    expect(config().upstreamUrl).toBe("http://10.0.0.5:20124");
  });

  it("refuses a URL that embeds credentials, without echoing them", () => {
    // Node rejects a request whose URL carries userinfo, so such a deployment
    // could never reach its upstream — while the password travelled into every
    // caller-visible failure message and into /admin/config and /admin/status.
    setEnv("OPENCODE_SERVER_URL", "http://opencode:supersecret@10.0.0.5:20124");
    let thrown: Error | undefined;
    try {
      config();
    } catch (error) {
      thrown = error as Error;
    }
    expect(thrown?.message).toMatch(/OPENCODE_SERVER_URL/);
    expect(thrown?.message).not.toContain("supersecret");
  });
});

describe(".env.example", () => {
  const EXPECTED_ACTIVE = new Map<string, string>([
    ["OPENCODE_API_KEYS", DEFAULT_API_KEY],
    ["HOST", "127.0.0.1"],
    ["PORT", "20123"],
  ]);

  it("only activates assignments that match the built-in defaults", () => {
    // `.env.example` documents that the values shown are the built-in defaults,
    // and `pnpm setup` copies it verbatim into `.env`. An uncommented assignment
    // that is NOT a default (for example a pinned OPENCODE_SERVER_URL) silently
    // changes the documented quickstart behaviour, so pin the invariant here.
    const file = readFileSync(new URL("../.env.example", import.meta.url), "utf8");
    const active = file
      .split(/\r?\n/)
      .map((line, index) => ({ line: line.trim(), number: index + 1 }))
      .filter(({ line }) => /^[A-Z][A-Z0-9_]*=/.test(line));

    expect(active.length).toBeGreaterThan(0);
    for (const { line, number } of active) {
      const [name = "", value = ""] = line.split("=", 2);
      expect(
        EXPECTED_ACTIVE.get(name),
        `.env.example:${number} activates ${name}="${value}", which is not a documented built-in default`,
      ).toBe(value);
    }
  });
});

describe("HTTP server shutdown and CORS", () => {
  it("closes idle connections without destroying in-flight requests", async () => {
    // `true` would call server.closeAllConnections() inside Fastify's onClose
    // hook, destroying active requests at t=0 and making the bounded drain in
    // src/http/shutdown.ts dead code. `"idle"` is the documented pairing.
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    expect(app.initialConfig.forceCloseConnections).toBe("idle");
    await app.close();
  });

  it("answers an allowed preflight with the SDK headers and the request id exposed", async () => {
    const ctx = createTestContext({ config: { corsOrigins: ["https://app.example"] } });
    const app = await buildServer(ctx);

    const response = await app.inject({
      method: "OPTIONS",
      url: "/v1/chat/completions",
      headers: { origin: "https://app.example", "access-control-request-method": "POST" },
    });

    expect(response.statusCode).toBe(204);
    expect(response.headers["access-control-allow-origin"]).toBe("https://app.example");
    const allowed = String(response.headers["access-control-allow-headers"]);
    for (const header of [
      "authorization",
      "x-api-key",
      "x-conversation-id",
      "anthropic-version",
      "anthropic-dangerous-direct-browser-access",
      "openai-organization",
      "openai-project",
      "x-stainless-lang",
    ]) {
      expect(allowed).toContain(header);
    }
    expect(String(response.headers["access-control-expose-headers"])).toContain("x-request-id");

    await app.close();
  });

  it("omits the CORS headers for an origin that is not allowed", async () => {
    const ctx = createTestContext({ config: { corsOrigins: ["https://app.example"] } });
    const app = await buildServer(ctx);

    const response = await app.inject({
      method: "OPTIONS",
      url: "/v1/chat/completions",
      headers: { origin: "https://evil.example", "access-control-request-method": "POST" },
    });

    expect(response.statusCode).toBe(204);
    expect(response.headers["access-control-allow-origin"]).toBeUndefined();
    expect(response.headers["access-control-allow-headers"]).toBeUndefined();

    await app.close();
  });

  it("allows any origin when the allow-list is *", async () => {
    const ctx = createTestContext({ config: { corsOrigins: ["*"] } });
    const app = await buildServer(ctx);

    const response = await app.inject({
      method: "GET",
      url: "/health",
      headers: { origin: "https://anything.example" },
    });

    expect(response.headers["access-control-allow-origin"]).toBe("*");
    expect(response.headers["vary"]).toBe("origin");

    await app.close();
  });
});

describe("OPENCODE_ALLOW_PRIVATE_MEDIA_URLS (A1)", () => {
  it("is disabled by default so the SSRF guard is on out of the box", () => {
    setEnv("OPENCODE_ALLOW_PRIVATE_MEDIA_URLS", undefined);
    expect(config().allowPrivateMediaUrls).toBe(false);
  });

  it("can be re-enabled explicitly for a trusted deployment", () => {
    setEnv("OPENCODE_ALLOW_PRIVATE_MEDIA_URLS", "true");
    expect(config().allowPrivateMediaUrls).toBe(true);
  });

  it("warns only when the guard is off and HOST is reachable from the network", () => {
    expect(privateMediaUrlWarning({ host: "127.0.0.1", allowPrivateMediaUrls: true })).toBeUndefined();
    expect(privateMediaUrlWarning({ host: "::1", allowPrivateMediaUrls: true })).toBeUndefined();
    expect(privateMediaUrlWarning({ host: "localhost", allowPrivateMediaUrls: true })).toBeUndefined();
    expect(privateMediaUrlWarning({ host: "0.0.0.0", allowPrivateMediaUrls: true })).toContain(
      "OPENCODE_ALLOW_PRIVATE_MEDIA_URLS",
    );
    expect(privateMediaUrlWarning({ host: "10.0.0.5", allowPrivateMediaUrls: true })).toContain("SSRF");
    // The guard being on is the default and is never noisy.
    expect(privateMediaUrlWarning({ host: "0.0.0.0", allowPrivateMediaUrls: false })).toBeUndefined();
  });

  it("recognises the loopback spellings, including the whole 127/8 block", () => {
    expect(isLoopbackHost("127.0.0.1")).toBe(true);
    expect(isLoopbackHost("127.1.2.3")).toBe(true);
    expect(isLoopbackHost("[::1]")).toBe(true);
    expect(isLoopbackHost("LOCALHOST")).toBe(true);
    expect(isLoopbackHost("0.0.0.0")).toBe(false);
    expect(isLoopbackHost("192.168.1.10")).toBe(false);
  });
});

describe("OPENCODE_METRICS_TOKEN and the rate-limit variables (A2, A10)", () => {
  it("reads the scrape token and leaves it unset by default", () => {
    setEnv("OPENCODE_METRICS_TOKEN", undefined);
    expect(config().metricsToken).toBeUndefined();
    setEnv("OPENCODE_METRICS_TOKEN", "scrape-secret");
    expect(config().metricsToken).toBe("scrape-secret");
  });

  it("disables the limiter by default so existing deployments are unchanged", () => {
    setEnv("OPENCODE_RATE_LIMIT_RPM", undefined);
    setEnv("OPENCODE_RATE_LIMIT_BURST", undefined);
    const resolved = config();
    expect(resolved.rateLimitRpm).toBe(0);
    expect(resolved.rateLimitBurst).toBe(0);
  });

  it("parses the rate-limit variables and clamps a negative value to 0", () => {
    setEnv("OPENCODE_RATE_LIMIT_RPM", "60");
    setEnv("OPENCODE_RATE_LIMIT_BURST", "5");
    expect(config().rateLimitRpm).toBe(60);
    expect(config().rateLimitBurst).toBe(5);

    setEnv("OPENCODE_RATE_LIMIT_RPM", "-10");
    expect(config().rateLimitRpm).toBe(0);
  });

  it("clamps an out-of-range RPM instead of disabling the limiter (S-01)", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    try {
      // Above `Number.MAX_SAFE_INTEGER`, `parseStrictInt()` rejects the value and
      // the default `0` used to win — the operator asking for the strictest
      // possible limit got no limiter at all.
      setEnv("OPENCODE_RATE_LIMIT_RPM", "999999999999999999999");
      const resolved = config();
      expect(resolved.rateLimitRpm).toBe(1_000_000);
      expect(createRateLimiters(resolved).api.enabled).toBe(true);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining("OPENCODE_RATE_LIMIT_RPM"));
    } finally {
      warn.mockRestore();
    }
  });

  it("does not let a typo disable the limiter (S-01)", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    try {
      // `0` means "limiter disabled", so falling back to the documented default
      // on an unparsable value switched the control *off* for an operator who
      // had clearly asked for a limit. A working fallback is used instead.
      setEnv("OPENCODE_RATE_LIMIT_RPM", "60rpm");
      const resolved = config();
      expect(resolved.rateLimitRpm).toBeGreaterThan(0);
      expect(createRateLimiters(resolved).api.enabled).toBe(true);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining("OPENCODE_RATE_LIMIT_RPM"));
    } finally {
      warn.mockRestore();
    }
  });

  it("warns when an integer is clamped to its documented range (S-02)", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    try {
      setEnv("PORT", "70000");
      expect(config().port).toBe(65_535);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining("PORT"));

      warn.mockClear();
      setEnv("OPENCODE_MAX_ATTACHMENTS", "0");
      expect(config().maxAttachments).toBe(1);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining("OPENCODE_MAX_ATTACHMENTS"));
    } finally {
      warn.mockRestore();
    }
  });
});

describe("OPENCODE_TRUST_PROXY grammar (SEC-10)", () => {
  it("keeps every boolean word working exactly as before", () => {
    for (const value of ["true", "yes", "on", "enabled", "TRUE"]) {
      setEnv("OPENCODE_TRUST_PROXY", value);
      expect(config().trustProxy, `${value} must mean true`).toBe(true);
    }
    for (const value of ["false", "no", "off", "disabled"]) {
      setEnv("OPENCODE_TRUST_PROXY", value);
      expect(config().trustProxy, `${value} must mean false`).toBe(false);
    }
    setEnv("OPENCODE_TRUST_PROXY", undefined);
    expect(config().trustProxy).toBe(false);
  });

  it("reads a positive integer as a hop count", () => {
    // `1` is a hop count, not a synonym for `true`: trusting only the immediate
    // peer is strictly safer than trusting every hop, and `true` keeps working.
    setEnv("OPENCODE_TRUST_PROXY", "1");
    expect(config().trustProxy).toBe(1);
    setEnv("OPENCODE_TRUST_PROXY", "2");
    expect(config().trustProxy).toBe(2);
    // `0` means "trust nothing", like the boolean false spellings.
    setEnv("OPENCODE_TRUST_PROXY", "0");
    expect(config().trustProxy).toBe(false);
  });

  it("accepts a comma-separated IP/CIDR allow-list", () => {
    setEnv("OPENCODE_TRUST_PROXY", "10.0.0.0/8, 192.168.0.0/16,::1");
    expect(config().trustProxy).toEqual(["10.0.0.0/8", "192.168.0.0/16", "::1"]);
  });

  it("accepts a single IP or CIDR entry", () => {
    // One trusted proxy is the common case, so the list parse must not require a
    // comma: otherwise the value warns and silently trusts nothing.
    setEnv("OPENCODE_TRUST_PROXY", "10.0.0.0/8");
    expect(config().trustProxy).toEqual(["10.0.0.0/8"]);
    setEnv("OPENCODE_TRUST_PROXY", "::1");
    expect(config().trustProxy).toEqual(["::1"]);
  });

  it("rejects an entry Fastify's proxy-addr cannot compile", () => {
    // These used to pass the shape check and then throw inside the `Fastify()`
    // constructor, so a typo took the gateway down with a raw stack trace instead
    // of warning and falling back to `false`.
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);

    for (const value of ["999.999.999.999", "10.0.0.0/33", "2001:db8::/129", "abc", ":::", "::1%eth0"]) {
      warn.mockClear();
      setEnv("OPENCODE_TRUST_PROXY", value);
      expect(config().trustProxy, value).toBe(false);
      expect(warn, value).toHaveBeenCalledTimes(1);
    }
  });

  it("rejects a prefix so wide that the allow-list stops constraining anything", () => {
    // `/0` was already refused, but `0.0.0.0/1` and `::/1` were not: `proxy-addr`
    // reads them as trusting half the address space, so any caller could forge
    // `x-forwarded-for` and steer `request.ip` (the credential-less rate-limit
    // bucket and every access-log line).
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);

    for (const value of ["0.0.0.0/0", "0.0.0.0/1", "::/0", "::/1", "/24"]) {
      warn.mockClear();
      setEnv("OPENCODE_TRUST_PROXY", value);
      expect(config().trustProxy, value).toBe(false);
      expect(warn, value).toHaveBeenCalledTimes(1);
    }

    // The documented real-deployment forms stay usable.
    for (const value of ["10.0.0.0/8", "172.16.0.0/12", "fd00::/8", "127.0.0.1", "::1"]) {
      warn.mockClear();
      setEnv("OPENCODE_TRUST_PROXY", value);
      expect(config().trustProxy, value).not.toBe(false);
    }
  });

  it("warns and falls back to false for an unparseable value", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);

    setEnv("OPENCODE_TRUST_PROXY", "behind-a-proxy");
    expect(config().trustProxy).toBe(false);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(String(warn.mock.calls[0]?.[0])).toContain("OPENCODE_TRUST_PROXY");
    // Never echo the value: an operator can paste a secret into the wrong variable.
    expect(String(warn.mock.calls[0]?.[0])).not.toContain("behind-a-proxy");

    warn.mockClear();
    setEnv("OPENCODE_TRUST_PROXY", "10.0.0.0/8,not-an-address");
    expect(config().trustProxy).toBe(false);
    expect(warn).toHaveBeenCalledTimes(1);

    warn.mockClear();
    setEnv("OPENCODE_TRUST_PROXY", "-3");
    expect(config().trustProxy).toBe(false);
    expect(warn).toHaveBeenCalledTimes(1);
  });
});

describe("OPENCODE_ADMIN_API_KEYS operator tier (SEC-11)", () => {
  it("is empty when unset, so every general key keeps working", () => {
    setEnv("OPENCODE_ADMIN_API_KEYS", undefined);
    expect(config().adminApiKeys).toEqual([]);
  });

  it("parses the list and keeps an explicit empty value a startup error", () => {
    setEnv("OPENCODE_ADMIN_API_KEYS", "operator-a, operator-b");
    expect(config().adminApiKeys).toEqual(["operator-a", "operator-b"]);

    setEnv("OPENCODE_ADMIN_API_KEYS", " , ");
    expect(() => config()).toThrow(/OPENCODE_ADMIN_API_KEYS/);
  });
});

describe("OPENCODE_BODY_TIMEOUT_MS (SEC-14)", () => {
  it("defaults to five minutes and enforces the one-second floor", () => {
    setEnv("OPENCODE_BODY_TIMEOUT_MS", undefined);
    expect(config().bodyTimeoutMs).toBe(300_000);

    setEnv("OPENCODE_BODY_TIMEOUT_MS", "1500");
    expect(config().bodyTimeoutMs).toBe(1500);

    setEnv("OPENCODE_BODY_TIMEOUT_MS", "10");
    expect(config().bodyTimeoutMs).toBe(1000);
  });

  it("falls back to the default for a non-numeric value", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    setEnv("OPENCODE_BODY_TIMEOUT_MS", "5m");
    expect(config().bodyTimeoutMs).toBe(300_000);
    expect(warn).toHaveBeenCalledTimes(1);
  });
});

describe("OPENCODE_DRAIN_MS", () => {
  it("defaults to the shared DEFAULT_DRAIN_MS bound", () => {
    setEnv("OPENCODE_DRAIN_MS", undefined);
    expect(DEFAULT_DRAIN_MS).toBe(10_000);
    expect(config().drainMs).toBe(DEFAULT_DRAIN_MS);
  });

  it("reads the configured drain bound and accepts 0", () => {
    setEnv("OPENCODE_DRAIN_MS", "2500");
    expect(config().drainMs).toBe(2500);
    // `0` closes the HTTP server immediately instead of waiting for the default
    // ten seconds.
    setEnv("OPENCODE_DRAIN_MS", "0");
    expect(config().drainMs).toBe(0);
  });

  it("clamps a value outside the documented [0, 600000] range", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    try {
      setEnv("OPENCODE_DRAIN_MS", "-1");
      expect(config().drainMs).toBe(0);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining("OPENCODE_DRAIN_MS"));

      warn.mockClear();
      setEnv("OPENCODE_DRAIN_MS", "900000");
      expect(config().drainMs).toBe(600_000);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining("OPENCODE_DRAIN_MS"));
    } finally {
      warn.mockRestore();
    }
  });
});

describe("OPENCODE_SSE_HEARTBEAT_MS and OPENCODE_SSE_DRAIN_TIMEOUT_MS", () => {
  afterEach(() => {
    vi.useRealTimers();
    sseProbe.writers.length = 0;
  });

  it("defaults to the SseWriter defaults", () => {
    setEnv("OPENCODE_SSE_HEARTBEAT_MS", undefined);
    setEnv("OPENCODE_SSE_DRAIN_TIMEOUT_MS", undefined);
    const resolved = config();
    expect(resolved.sseHeartbeatMs).toBe(15_000);
    expect(resolved.sseDrainTimeoutMs).toBe(5_000);
  });

  it("reads the configured values, with 0 disabling the heartbeat", () => {
    setEnv("OPENCODE_SSE_HEARTBEAT_MS", "2500");
    setEnv("OPENCODE_SSE_DRAIN_TIMEOUT_MS", "0");
    const resolved = config();
    expect(resolved.sseHeartbeatMs).toBe(2500);
    expect(resolved.sseDrainTimeoutMs).toBe(0);

    setEnv("OPENCODE_SSE_HEARTBEAT_MS", "0");
    expect(config().sseHeartbeatMs).toBe(0);
  });

  it("clamps out-of-range values to the documented bounds", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    try {
      // The heartbeat range is "0 or 1000-600000": a sub-second interval would
      // write comment frames in a tight loop.
      setEnv("OPENCODE_SSE_HEARTBEAT_MS", "10");
      expect(config().sseHeartbeatMs).toBe(1_000);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining("OPENCODE_SSE_HEARTBEAT_MS"));

      warn.mockClear();
      setEnv("OPENCODE_SSE_HEARTBEAT_MS", "9000000");
      expect(config().sseHeartbeatMs).toBe(600_000);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining("OPENCODE_SSE_HEARTBEAT_MS"));

      warn.mockClear();
      setEnv("OPENCODE_SSE_DRAIN_TIMEOUT_MS", "-1");
      expect(config().sseDrainTimeoutMs).toBe(0);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining("OPENCODE_SSE_DRAIN_TIMEOUT_MS"));

      warn.mockClear();
      setEnv("OPENCODE_SSE_DRAIN_TIMEOUT_MS", "900000");
      expect(config().sseDrainTimeoutMs).toBe(600_000);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining("OPENCODE_SSE_DRAIN_TIMEOUT_MS"));
    } finally {
      warn.mockRestore();
    }
  });

  it("falls back to the defaults for a value that is not a whole integer", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    setEnv("OPENCODE_SSE_HEARTBEAT_MS", "15s");
    setEnv("OPENCODE_SSE_DRAIN_TIMEOUT_MS", "5s");
    const resolved = config();
    expect(resolved.sseHeartbeatMs).toBe(15_000);
    expect(resolved.sseDrainTimeoutMs).toBe(5_000);
    expect(warn).toHaveBeenCalledWith(expect.stringContaining("OPENCODE_SSE_HEARTBEAT_MS"));
    expect(warn).toHaveBeenCalledWith(expect.stringContaining("OPENCODE_SSE_DRAIN_TIMEOUT_MS"));
  });

  it("passes the configured values to SseWriter on every streaming surface", async () => {
    const ctx = createTestContext({ config: { sseHeartbeatMs: 4_321, sseDrainTimeoutMs: 2_345 } });
    const app = await buildServer(ctx);
    const headers = { authorization: "Bearer test-key" };
    const model = "opencode/big-pickle";

    const chat = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers,
      payload: { model, messages: [{ role: "user", content: "Hi" }], stream: true },
    });
    const completions = await app.inject({
      method: "POST",
      url: "/v1/completions",
      headers,
      payload: { model, prompt: "Hi", stream: true },
    });
    const responses = await app.inject({
      method: "POST",
      url: "/v1/responses",
      headers,
      payload: { model, input: "Hi", stream: true },
    });
    const messages = await app.inject({
      method: "POST",
      url: "/v1/messages",
      headers,
      payload: { model, max_tokens: 16, messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    expect([chat.statusCode, completions.statusCode, responses.statusCode, messages.statusCode]).toEqual([
      200, 200, 200, 200,
    ]);
    // The four adapters used to construct `new SseWriter(reply)` with no options,
    // so neither knob could be configured without editing source.
    expect(sseProbe.writers).toHaveLength(4);
    for (const options of sseProbe.writers) {
      expect(options).toEqual({ heartbeatMs: 4_321, drainTimeoutMs: 2_345 });
    }

    await app.close();
  });

  it("emits heartbeat comment frames on the configured interval", async () => {
    // Only `setInterval`/`clearInterval` are faked, so the request pipeline keeps
    // its real timers while the fake clock can fire the heartbeat the writer
    // installed with the configured interval.
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    sseProbe.opened = 0;

    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const ctx = createTestContext({ config: { sseHeartbeatMs: 1_000 } });
    // The scripted runner yields the whole turn at once, so the stream is held
    // open by a runner that parks between the first event (which opens the
    // writer) and the terminal one.
    Object.assign(ctx, {
      completion: {
        collect: ctx.completion.collect,
        run: async function* (): AsyncGenerator<CompletionEvent> {
          yield {
            kind: "start",
            sessionId: "ses_heartbeat",
            messageId: "msg_heartbeat",
            model: "opencode/big-pickle",
            agent: "build",
            reusedSession: false,
            reasoningEnabled: false,
          };
          await gate;
          yield { kind: "end", finishReason: "stop", usage: { ...EMPTY_USAGE }, messageId: "msg_heartbeat" };
        },
      },
    });
    const app = await buildServer(ctx);

    const pending = app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: { authorization: "Bearer test-key" },
      payload: { model: "opencode/big-pickle", messages: [{ role: "user", content: "Hi" }], stream: true },
    });

    // Wait until the writer is open (the heartbeat is armed by `open()`), then
    // fire the configured interval before the turn is allowed to finish.
    for (let attempt = 0; attempt < 200 && sseProbe.opened === 0; attempt += 1) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    expect(sseProbe.opened).toBe(1);
    await vi.advanceTimersByTimeAsync(1_000);
    release?.();

    const response = await pending;
    expect(response.statusCode).toBe(200);
    expect(response.body).toContain(": keep-alive");
    expect(sseProbe.writers[0]).toEqual({ heartbeatMs: 1_000, drainTimeoutMs: 5_000 });

    await app.close();
  });
});

describe("logger redaction (A4)", () => {
  it("redacts every spelling of a secret field, at every nesting level", () => {
    const lines: string[] = [];
    const destination = {
      write: (line: string) => {
        lines.push(line);
      },
    } as unknown as DestinationStream;
    const log = pino(loggerOptions(config({ logLevel: "info" })), destination);

    log.info(
      {
        upstreamPassword: "secret-upstream-password",
        password: "secret-top-level-password",
        apiKey: "secret-top-level-api-key",
        headers: { authorization: "Bearer secret-header-token", "x-api-key": "secret-header-api-key" },
        nested: {
          authorization: "Bearer secret-nested-token",
          password: "secret-nested-password",
          apiKey: "secret-nested-api-key-field",
          upstreamPassword: "secret-nested-upstream-password",
        },
        envelope: {
          inner: {
            authorization: "Bearer secret-deep-token",
            "x-api-key": "secret-deep-api-key",
            password: "secret-deep-password",
            apiKey: "secret-deep-api-key-field",
            upstreamPassword: "secret-deep-upstream-password",
          },
        },
        // The callback-style shape a pino hook sees when a request object is
        // nested two levels deep: `{ context: { body: { ... } } }` and
        // `{ context: { headers: { ... } } }`. Depth three used to be uncovered,
        // so a credential logged there reached the log line verbatim.
        context: {
          headers: {
            authorization: "Bearer secret-context-token",
            "x-api-key": "secret-context-api-key",
          },
          body: { password: "secret-context-password", apiKey: "secret-context-api-key-field" },
        },
      },
      "redaction check",
    );

    const output = lines.join("");
    expect(output).toContain("[redacted]");
    for (const secret of [
      "secret-upstream-password",
      "secret-top-level-password",
      "secret-top-level-api-key",
      "secret-header-token",
      "secret-header-api-key",
      "secret-nested-token",
      "secret-nested-password",
      "secret-nested-api-key-field",
      "secret-nested-upstream-password",
      "secret-deep-token",
      "secret-deep-api-key",
      "secret-deep-password",
      "secret-deep-api-key-field",
      "secret-deep-upstream-password",
      "secret-context-token",
      "secret-context-api-key",
      "secret-context-password",
      "secret-context-api-key-field",
    ]) {
      expect(output).not.toContain(secret);
    }
  });
});
// --------------------------------------------------------------------- P3a ---

describe("P3a: OPENCODE_REASONING_FIELD is validated like the other enums", () => {
  it("accepts both documented values, case-insensitively", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);

    setEnv("OPENCODE_REASONING_FIELD", "both");
    expect(config().reasoningField).toBe("both");
    setEnv("OPENCODE_REASONING_FIELD", "BOTH");
    expect(config().reasoningField).toBe("both");
    setEnv("OPENCODE_REASONING_FIELD", "reasoning_content");
    expect(config().reasoningField).toBe("reasoning_content");

    expect(warn).not.toHaveBeenCalled();
  });

  it("warns and falls back to reasoning_content for a typo instead of swallowing it", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    setEnv("OPENCODE_REASONING_FIELD", "boht");

    expect(config().reasoningField).toBe("reasoning_content");
    expect(warn).toHaveBeenCalledTimes(1);
    const message = String(warn.mock.calls[0]?.[0]);
    expect(message).toContain("OPENCODE_REASONING_FIELD");
    // The existing warning style names the variable and the default it used.
    expect(message).toContain("reasoning_content");
    // The value is never echoed: an operator can paste a secret into any variable.
    expect(message).not.toContain("boht");
  });

  it("keeps the documented default when the variable is unset", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    setEnv("OPENCODE_REASONING_FIELD", undefined);

    expect(config().reasoningField).toBe("reasoning_content");
    expect(warn).not.toHaveBeenCalled();
  });

  it("still validates OPENCODE_REASONING_DEFAULT through the same helper", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);

    for (const value of ["off", "on-request", "always"]) {
      setEnv("OPENCODE_REASONING_DEFAULT", value);
      expect(config().reasoningDefault, value).toBe(value);
    }
    expect(warn).not.toHaveBeenCalled();

    setEnv("OPENCODE_REASONING_DEFAULT", "alway");
    expect(config().reasoningDefault).toBe("on-request");
    expect(warn).toHaveBeenCalledTimes(1);
    expect(String(warn.mock.calls[0]?.[0])).toContain("OPENCODE_REASONING_DEFAULT");
  });
});
