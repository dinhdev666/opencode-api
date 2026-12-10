/**
 * Regression tests for the accepted configuration findings H2 and H3.
 *
 * H2 pins the finite ceiling of every timer-backed integer: Node clamps a
 * `setTimeout` delay above `2^31 - 1` to **1 ms** with a `TimeoutOverflowWarning`,
 * so a documented-legal "effectively unlimited" timeout used to destroy every
 * connection or abort every download immediately. H3 pins the startup report of
 * the published built-in key on every credential tier, not only
 * `OPENCODE_API_KEYS`.
 */
import os from "node:os";
import { afterEach, describe, expect, it, vi } from "vitest";
import { DEFAULT_API_KEY, loadConfig, resetConfigCache, type Config } from "../src/config.js";
import { defaultKeyExposureWarning } from "../src/startup.js";

/** Largest delay `setTimeout` can represent. */
const MAX_TIMER_MS = 2 ** 31 - 1;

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
    logLevel: "silent",
    metricsEnabled: false,
    ...overrides,
  } as Partial<Config>);
}

type TimerField = "bodyTimeoutMs" | "upstreamRequestTimeoutMs" | "mediaFetchTimeoutMs";

afterEach(() => {
  for (const [name, value] of savedEnv) {
    if (value === undefined) delete process.env[name];
    else process.env[name] = value;
  }
  savedEnv.clear();
  resetConfigCache();
  vi.restoreAllMocks();
});

// ---------------------------------------------------------------------- H2 ---

describe("H2 timer-backed values are clamped to Node's timer limit", () => {
  it("clamps OPENCODE_BODY_TIMEOUT_MS to 2^31 - 1 and warns, naming the variable", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    setEnv("OPENCODE_BODY_TIMEOUT_MS", "2592000000");

    expect(resolve().bodyTimeoutMs).toBe(MAX_TIMER_MS);
    expect(warn).toHaveBeenCalledTimes(1);
    // The variable name is logged; the operator's value is not echoed.
    expect(String(warn.mock.calls[0]?.[0])).toContain("OPENCODE_BODY_TIMEOUT_MS");
    expect(String(warn.mock.calls[0]?.[0])).toContain(String(MAX_TIMER_MS));
  });

  it("clamps every other timer-backed variable the same way", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const cases: ReadonlyArray<readonly [string, TimerField]> = [
      ["OPENCODE_REQUEST_TIMEOUT_MS", "upstreamRequestTimeoutMs"],
      ["OPENCODE_MEDIA_FETCH_TIMEOUT_MS", "mediaFetchTimeoutMs"],
    ];

    for (const [variable, field] of cases) {
      warn.mockClear();
      setEnv(variable, "2592000000");

      const value: number = resolve()[field];
      expect(value, variable).toBe(MAX_TIMER_MS);
      expect(warn, variable).toHaveBeenCalledTimes(1);
      expect(String(warn.mock.calls[0]?.[0]), variable).toContain(variable);

      setEnv(variable, undefined);
    }
  });

  it("keeps the documented defaults when the timer variables are unset", () => {
    for (const variable of [
      "OPENCODE_BODY_TIMEOUT_MS",
      "OPENCODE_REQUEST_TIMEOUT_MS",
      "OPENCODE_MEDIA_FETCH_TIMEOUT_MS",
    ]) {
      setEnv(variable, undefined);
    }
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);

    const config = resolve();
    expect(config.bodyTimeoutMs).toBe(300_000);
    expect(config.upstreamRequestTimeoutMs).toBe(600_000);
    expect(config.mediaFetchTimeoutMs).toBe(15_000);
    expect(warn).not.toHaveBeenCalled();
  });
});

// ---------------------------------------------------------------------- H3 ---

describe("H3 the published default key is reported on every credential tier", () => {
  it("reports the admin tier and names OPENCODE_ADMIN_API_KEYS", () => {
    const message = defaultKeyExposureWarning({
      host: "0.0.0.0",
      usingDefaultApiKey: false,
      allowNoAuth: false,
      adminApiKeys: [DEFAULT_API_KEY],
    });

    expect(message).toBeDefined();
    expect(message).toContain("OPENCODE_ADMIN_API_KEYS");
    expect(message).toContain(DEFAULT_API_KEY);
  });

  it("reports the metrics tier and names OPENCODE_METRICS_TOKEN", () => {
    const message = defaultKeyExposureWarning({
      host: "0.0.0.0",
      usingDefaultApiKey: false,
      allowNoAuth: false,
      metricsToken: DEFAULT_API_KEY,
    });

    expect(message).toBeDefined();
    expect(message).toContain("OPENCODE_METRICS_TOKEN");
    expect(message).toContain(DEFAULT_API_KEY);
  });

  it("stays undefined on a loopback host and for a real admin key", () => {
    expect(
      defaultKeyExposureWarning({
        host: "127.0.0.1",
        usingDefaultApiKey: false,
        allowNoAuth: false,
        adminApiKeys: [DEFAULT_API_KEY],
        metricsToken: DEFAULT_API_KEY,
      }),
    ).toBeUndefined();

    expect(
      defaultKeyExposureWarning({
        host: "0.0.0.0",
        usingDefaultApiKey: false,
        allowNoAuth: false,
        adminApiKeys: ["a-real-admin-secret"],
        metricsToken: "a-real-metrics-secret",
      }),
    ).toBeUndefined();
  });
});