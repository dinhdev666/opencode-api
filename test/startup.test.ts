/**
 * Startup validation notes.
 *
 * `defaultKeyExposureError()` is the fail-closed guard for the documented
 * container quickstart (`HOST=0.0.0.0` plus the API key published in the
 * repository); `src/index.ts` writes it to stderr and exits 1.
 */
import fs from "node:fs";
import { describe, expect, it } from "vitest";
import { DEFAULT_API_KEY } from "../src/config.js";
import {
  defaultApiKeyNote,
  defaultKeyExposureError,
  isLoopbackHost,
  metricsPublicWarning,
  privateMediaUrlWarning,
  trustProxyWarning,
} from "../src/startup.js";

/** Base configuration for the guard: default key, auth required, exposed host. */
const EXPOSED = { host: "0.0.0.0", usingDefaultApiKey: true, allowNoAuth: false };

describe("defaultKeyExposureError", () => {
  it("refuses the exposed host with the published default key", () => {
    const message = defaultKeyExposureError(EXPOSED);

    expect(message).toBeDefined();
    expect(message).toContain("OPENCODE_API_KEYS");
    expect(message).toContain(DEFAULT_API_KEY);
    expect(message).toContain("HOST=0.0.0.0");
  });

  it("allows a loopback bind with the default key", () => {
    for (const host of ["127.0.0.1", "127.5.5.5", "::1", "localhost", "::ffff:127.0.0.1", "[::1]"]) {
      expect(defaultKeyExposureError({ ...EXPOSED, host })).toBeUndefined();
    }
  });

  it("does not refuse the expanded or IPv4-mapped spellings of loopback", () => {
    // A string set used to know only `::1` and `[::1]`, so these three valid
    // loopback spellings were treated as network-reachable and the guard
    // refused a bind no other machine can reach.
    for (const host of ["0:0:0:0:0:0:0:1", "[0:0:0:0:0:0:0:1]", "::ffff:7f00:1"]) {
      expect(isLoopbackHost(host)).toBe(true);
      expect(defaultKeyExposureError({ ...EXPOSED, host })).toBeUndefined();
    }
  });

  it("allows an exposed bind with a real key", () => {
    expect(defaultKeyExposureError({ ...EXPOSED, usingDefaultApiKey: false })).toBeUndefined();
  });

  it("allows an exposed bind when authentication is disabled on purpose", () => {
    expect(defaultKeyExposureError({ ...EXPOSED, allowNoAuth: true })).toBeUndefined();
  });

  it("does not refuse a hostname it cannot classify as network-reachable by accident", () => {
    // A DNS name is not loopback, so the guard applies.
    expect(defaultKeyExposureError({ ...EXPOSED, host: "gateway.example.com" })).toBeDefined();
  });
});

describe("isLoopbackHost", () => {
  it("accepts the whole 127.0.0.0/8 block and the literal names only", () => {
    expect(isLoopbackHost("127.0.0.1")).toBe(true);
    expect(isLoopbackHost("127.255.255.254")).toBe(true);
    expect(isLoopbackHost("  LOCALHOST  ")).toBe(true);
    expect(isLoopbackHost("0.0.0.0")).toBe(false);
    expect(isLoopbackHost("192.168.1.10")).toBe(false);
    expect(isLoopbackHost("127.0.0.1.evil.example")).toBe(false);
  });

  it("classifies every loopback spelling and stays fail-closed otherwise (I-06)", () => {
    for (const host of [
      "127.0.0.1",
      "127.9.9.9",
      "::1",
      "[::1]",
      "0:0:0:0:0:0:0:1",
      "[0:0:0:0:0:0:0:1]",
      "::ffff:127.0.0.1",
      "::ffff:7f00:1",
      "localhost",
      "LOCALHOST",
    ]) {
      expect(isLoopbackHost(host), host).toBe(true);
    }
    for (const host of [
      "0.0.0.0",
      "::",
      "8.8.8.8",
      "2001:db8::1",
      "::ffff:8.8.8.8",
      "127.1",
      "127.0.0.1.evil.example",
      "gateway.example.com",
      "",
    ]) {
      expect(isLoopbackHost(host), host).toBe(false);
    }
  });
});

describe("existing notes stay unchanged in shape", () => {
  it("still names the key in the informative note", () => {
    expect(defaultApiKeyNote("/srv/app")).toContain(DEFAULT_API_KEY);
  });

  it("still warns only for a non-loopback host with private media URLs", () => {
    expect(privateMediaUrlWarning({ host: "127.0.0.1", allowPrivateMediaUrls: true })).toBeUndefined();
    expect(privateMediaUrlWarning({ host: "0.0.0.0", allowPrivateMediaUrls: false })).toBeUndefined();
    expect(privateMediaUrlWarning({ host: "0.0.0.0", allowPrivateMediaUrls: true })).toContain("SSRF");
  });
});

describe("metricsPublicWarning", () => {
  const EXPOSED_METRICS = { host: "0.0.0.0", metricsEnabled: true, metricsPublic: true };

  it("warns when /metrics is anonymous on a reachable host", () => {
    const message = metricsPublicWarning(EXPOSED_METRICS);
    expect(message).toBeDefined();
    expect(message).toContain("HOST=0.0.0.0");
    expect(message).toContain("OPENCODE_METRICS_TOKEN");
  });

  it("stays silent on a loopback bind, with a token, or when metrics are off", () => {
    expect(metricsPublicWarning({ ...EXPOSED_METRICS, host: "127.0.0.1" })).toBeUndefined();
    expect(metricsPublicWarning({ ...EXPOSED_METRICS, metricsToken: "scrape-secret" })).toBeUndefined();
    expect(metricsPublicWarning({ ...EXPOSED_METRICS, metricsEnabled: false })).toBeUndefined();
    expect(metricsPublicWarning({ ...EXPOSED_METRICS, metricsPublic: false })).toBeUndefined();
  });
});

describe("trustProxyWarning", () => {
  it("warns when a hop count is trusted on a network-reachable bind", () => {
    // `hop < 1` makes the immediate peer the trusted hop, so `request.ip` is
    // taken from the caller's own `x-forwarded-for` entry — the identity the
    // anonymous and failed-auth rate-limit buckets use. Nothing said so at
    // startup before this warning existed.
    const message = trustProxyWarning({ host: "0.0.0.0", trustProxy: 1 });
    expect(message).toBeDefined();
    expect(message).toContain("HOST=0.0.0.0");
    expect(message).toContain("x-forwarded-for");
    expect(message).toContain("request.ip");
    // The supported form is named: a CIDR list only resolves the client address
    // through a declared proxy.
    expect(message).toContain("10.0.0.0/8");
  });

  it("warns for a bare true as well", () => {
    const message = trustProxyWarning({ host: "gateway.example.com", trustProxy: true });
    expect(message).toBeDefined();
    expect(message).toContain("OPENCODE_TRUST_PROXY");
  });

  it("stays silent on a loopback bind or when no hop is trusted", () => {
    for (const host of ["127.0.0.1", "127.5.5.5", "::1", "localhost"]) {
      expect(trustProxyWarning({ host, trustProxy: true }), host).toBeUndefined();
      expect(trustProxyWarning({ host, trustProxy: 2 }), host).toBeUndefined();
    }
    expect(trustProxyWarning({ host: "0.0.0.0", trustProxy: false })).toBeUndefined();
    expect(trustProxyWarning({ host: "0.0.0.0", trustProxy: 0 })).toBeUndefined();
    // A CIDR allow-list is the documented form: the caller cannot pick the
    // address unless a declared proxy peers with the gateway.
    expect(trustProxyWarning({ host: "0.0.0.0", trustProxy: ["10.0.0.0/8"] })).toBeUndefined();
  });
});

describe("entry point ordering (COR-10)", () => {
  it("registers the shutdown signals, including SIGHUP, before the upstream warm-up", () => {
    // The entry point cannot be driven in a unit test without starting a real
    // listener, so the ordering contract is pinned against its source: a signal
    // received during the warm-up must reach the handlers (the warm-up spawns
    // the child, and nothing else reclaims its internal port).
    const source = fs.readFileSync(new URL("../src/index.ts", import.meta.url), "utf8");
    const registered = source.indexOf('"SIGINT", "SIGTERM", "SIGHUP"');
    const warmUp = source.indexOf("events.start()");

    expect(registered).toBeGreaterThan(-1);
    expect(warmUp).toBeGreaterThan(-1);
    expect(registered).toBeLessThan(warmUp);
  });

  it("refuses to start before the informational default-key note", () => {
    const source = fs.readFileSync(new URL("../src/index.ts", import.meta.url), "utf8");
    const refusal = source.indexOf("defaultKeyExposureError(config)");
    const listen = source.indexOf("await app.listen(");

    expect(refusal).toBeGreaterThan(-1);
    expect(refusal).toBeLessThan(listen);
    // The refusal must print to stderr before exiting.
    const exit = source.indexOf("process.exit(1);", refusal);
    expect(exit).toBeGreaterThan(refusal);
    expect(source.slice(refusal, exit)).toContain("process.stderr.write");
  });
});
