import os from "node:os";
import { afterEach, describe, expect, it } from "vitest";
import { isAuthorized } from "../src/auth.js";
import { DEFAULT_API_KEY, loadConfig, resetConfigCache, type Config } from "../src/config.js";
import { buildServer } from "../src/server.js";
import { createTestContext } from "./helpers/context.js";

const KEY_VARS = ["OPENCODE_API_KEYS", "OPENCODE_API_KEY"] as const;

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