import { readFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { isAuthorized } from "../src/auth.js";
import { DEFAULT_API_KEY, loadConfig, resetConfigCache, type Config } from "../src/config.js";
import { buildServer } from "../src/server.js";
import { defaultApiKeyNote } from "../src/startup.js";
import { createTestContext } from "./helpers/context.js";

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