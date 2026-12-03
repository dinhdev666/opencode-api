import os from "node:os";
import { afterEach, describe, expect, it, vi } from "vitest";
import { isAuthorized } from "../src/auth.js";
import { DEFAULT_API_KEY, loadConfig, resetConfigCache, type Config } from "../src/config.js";
import { buildServer } from "../src/server.js";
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

  it("still uses the default key when the variable is unset", () => {
    setEnv("OPENCODE_API_KEYS", "");
    setEnv("OPENCODE_API_KEY", undefined);
    const resolved = config();
    expect(resolved.apiKeys).toEqual([DEFAULT_API_KEY]);
    expect(resolved.usingDefaultApiKey).toBe(true);
  });
});