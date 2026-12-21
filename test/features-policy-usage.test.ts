/**
 * Eleventh audit pass: per-key policies (F-01), windowed and persistent usage
 * accounting (F-02), and file-backed idempotency replay (F-09).
 *
 * Every HTTP case drives the real Fastify application through
 * `buildServer(ctx)` and `app.inject()`. Filesystem cases use a throwaway
 * directory under the OS temp folder and never touch the repository.
 */
import { createHash } from "node:crypto";
import { EventEmitter } from "node:events";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { loadConfig, resetConfigCache, type Config } from "../src/config.js";
import { IdempotencyStore } from "../src/http/idempotency.js";
import { buildServer } from "../src/server.js";
import { UsageLedger, type UsageLedgerEntry } from "../src/usage/ledger.js";
import { createTestContext, defaultScript } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/seaglass-alpha-free";
const CHAT = { model: MODEL, messages: [{ role: "user", content: "hello" }] };

const tempDirs: string[] = [];
const savedEnv = new Map<string, string | undefined>();

function setEnv(name: string, value: string | undefined): void {
  if (!savedEnv.has(name)) savedEnv.set(name, process.env[name]);
  if (value === undefined) delete process.env[name];
  else process.env[name] = value;
  resetConfigCache();
}

function tempDir(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-features-"));
  tempDirs.push(dir);
  return dir;
}

function fingerprint(credential: string): string {
  return `key:${createHash("sha256").update(credential, "utf8").digest("hex").slice(0, 16)}`;
}

function envConfig(overrides: Partial<Config> = {}): Config {
  return loadConfig({
    dataDir: os.tmpdir(),
    workdir: os.tmpdir(),
    logLevel: "silent",
    metricsEnabled: false,
    ...overrides,
  } as Partial<Config>);
}

function usageOf(
  inputTokens: number,
  outputTokens: number,
  reasoningTokens = 0,
  cacheReadTokens = 0,
  cacheWriteTokens = 0,
) {
  return {
    inputTokens,
    outputTokens,
    reasoningTokens,
    cacheReadTokens,
    cacheWriteTokens,
    totalTokens: inputTokens + outputTokens + reasoningTokens,
  };
}

function chatFor(credential: string, model = MODEL) {
  return {
    method: "POST" as const,
    url: "/v1/chat/completions",
    headers: { authorization: `Bearer ${credential}` },
    payload: { model, messages: [{ role: "user", content: "hello" }] },
  };
}

afterEach(() => {
  for (const [name, value] of savedEnv) {
    if (value === undefined) delete process.env[name];
    else process.env[name] = value;
  }
  savedEnv.clear();
  resetConfigCache();
  vi.restoreAllMocks();
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) fs.rmSync(dir, { recursive: true, force: true });
  }
});

// ---------------------------------------------------------------------- F-01 ---

describe("F-01 key policy configuration", () => {
  it("leaves policies and persistence paths unset by default", () => {
    setEnv("OPENCODE_KEY_POLICIES", undefined);
    setEnv("OPENCODE_USAGE_LEDGER_PATH", undefined);
    setEnv("OPENCODE_IDEMPOTENCY_PATH", undefined);
    const resolved = envConfig();
    expect(resolved.keyPolicies).toBeUndefined();
    expect(resolved.usageLedgerPath).toBeUndefined();
    expect(resolved.idempotencyPath).toBeUndefined();
  });

  it("normalises literal configured keys and fingerprints to non-reversible policy IDs", () => {
    const literal = "tenant-secret-key";
    const fingerprintOnly = fingerprint("not-configured-in-this-process");
    const bareHex = createHash("sha256").update("another-secret", "utf8").digest("hex").slice(0, 16);
    setEnv("OPENCODE_API_KEYS", literal);
    setEnv(
      "OPENCODE_KEY_POLICIES",
      JSON.stringify({
        [literal]: {
          rpm: 120,
          burst: 4,
          models: ["opencode/big-pickle", "fast"],
          maxConcurrent: 2,
          tokenBudget: 1000,
          costBudget: 1.5,
        },
        [fingerprintOnly]: { rpm: 30 },
        [bareHex]: { burst: 2 },
      }),
    );

    const resolved = envConfig();
    expect(resolved.keyPolicies).toEqual({
      [fingerprint(literal)]: {
        rpm: 120,
        burst: 4,
        models: ["opencode/big-pickle", "fast"],
        maxConcurrent: 2,
        tokenBudget: 1000,
        costBudget: 1.5,
      },
      [fingerprintOnly]: { rpm: 30 },
      [`key:${bareHex}`]: { burst: 2 },
    });
    const serialised = JSON.stringify(resolved.keyPolicies);
    expect(serialised).not.toContain(literal);
    expect(serialised).not.toContain("not-configured-in-this-process");
  });

  it("resolves the optional usage ledger and idempotency paths", () => {
    const dir = tempDir();
    setEnv("OPENCODE_USAGE_LEDGER_PATH", path.join(dir, "usage.jsonl"));
    setEnv("OPENCODE_IDEMPOTENCY_PATH", path.join(dir, "idempotency.jsonl"));
    const resolved = envConfig();
    expect(resolved.usageLedgerPath).toBe(path.join(dir, "usage.jsonl"));
    expect(resolved.idempotencyPath).toBe(path.join(dir, "idempotency.jsonl"));
  });

  it.each([
    ["invalid JSON", "{not json"],
    ["a JSON array", "[]"],
    ["a non-object policy", JSON.stringify({ "tenant-secret-key": 5 })],
    ["an unknown policy field", JSON.stringify({ "tenant-secret-key": { rpm: 10, limit: 5 } })],
    ["a fractional rpm", JSON.stringify({ "tenant-secret-key": { rpm: 1.5 } })],
    ["a negative rpm", JSON.stringify({ "tenant-secret-key": { rpm: -1 } })],
    ["a zero maxConcurrent", JSON.stringify({ "tenant-secret-key": { maxConcurrent: 0 } })],
    ["a non-integer tokenBudget", JSON.stringify({ "tenant-secret-key": { tokenBudget: 1.5 } })],
    ["a negative costBudget", JSON.stringify({ "tenant-secret-key": { costBudget: -0.1 } })],
    ["a non-array models value", JSON.stringify({ "tenant-secret-key": { models: "opencode/big-pickle" } })],
    ["an empty model entry", JSON.stringify({ "tenant-secret-key": { models: [""] } })],
  ])("refuses startup for %s", (_label, value) => {
    setEnv("OPENCODE_API_KEYS", "tenant-secret-key");
    setEnv("OPENCODE_KEY_POLICIES", value);
    expect(() => envConfig()).toThrow(/OPENCODE_KEY_POLICIES/);
  });

  it("refuses an unknown literal target without echoing it", () => {
    setEnv("OPENCODE_API_KEYS", "tenant-secret-key");
    setEnv("OPENCODE_KEY_POLICIES", JSON.stringify({ "unknown-secret-key": { rpm: 10 } }));
    let message = "";
    try {
      envConfig();
    } catch (error) {
      message = error instanceof Error ? error.message : String(error);
    }
    expect(message).toContain("OPENCODE_KEY_POLICIES");
    expect(message).not.toContain("unknown-secret-key");
  });
});

describe("F-01 key policy enforcement", () => {
  it("applies a per-key rpm/burst limiter that overrides the global bucket for that key only", async () => {
    let runs = 0;
    const policyKey = fingerprint("tenant-a");
    const ctx = createTestContext({
      config: {
        apiKeys: ["tenant-a", "tenant-b"],
        rateLimitRpm: 1,
        rateLimitBurst: 1,
        keyPolicies: { [policyKey]: { rpm: 600, burst: 3 } },
      },
      script: (request) => {
        runs += 1;
        return defaultScript(request);
      },
    });
    const app = await buildServer(ctx);
    try {
      for (let index = 0; index < 3; index += 1) {
        const allowed = await app.inject(chatFor("tenant-a"));
        expect(allowed.statusCode, `policy request ${index + 1}`).toBe(200);
      }
      const limited = await app.inject(chatFor("tenant-a"));
      expect(limited.statusCode).toBe(429);
      expect(limited.json().error).toMatchObject({ type: "rate_limit_error", code: "rate_limit_exceeded" });
      expect(Number(limited.headers["retry-after"])).toBeGreaterThanOrEqual(1);
      expect(runs).toBe(3);

      // The other caller keeps the global 1 rpm / burst 1 bucket.
      expect((await app.inject(chatFor("tenant-b"))).statusCode).toBe(200);
      const otherLimited = await app.inject(chatFor("tenant-b"));
      expect(otherLimited.statusCode).toBe(429);
      expect(otherLimited.json().error.code).toBe("rate_limit_exceeded");
      expect(runs).toBe(4);
    } finally {
      await app.close();
    }
  });

  it("enforces a per-key model allow-list across aliases, bare names and variants", async () => {
    let runs = 0;
    const policyKey = fingerprint("tenant-a");
    const ctx = createTestContext({
      config: {
        apiKeys: ["tenant-a", "tenant-b"],
        modelAliases: { fast: "opencode/big-pickle" },
        keyPolicies: { [policyKey]: { models: ["fast", "opencode/seaglass-alpha-free"] } },
      },
      onRun: () => {
        runs += 1;
      },
    });
    const app = await buildServer(ctx);
    try {
      const denied = await app.inject(chatFor("tenant-a", "opencode/mimo-v2.6-flash-free"));
      expect(denied.statusCode).toBe(400);
      expect(denied.json().error).toMatchObject({
        type: "invalid_request_error",
        code: "key_model_denied",
        param: "model",
      });
      expect(runs).toBe(0);

      const deniedProvider = await app.inject(chatFor("tenant-a", "other/big-pickle"));
      expect(deniedProvider.statusCode).toBe(400);
      expect(deniedProvider.json().error.code).toBe("key_model_denied");
      expect(runs).toBe(0);

      expect((await app.inject(chatFor("tenant-a", "opencode/big-pickle"))).statusCode).toBe(200);
      expect((await app.inject(chatFor("tenant-a", "fast"))).statusCode).toBe(200);
      expect((await app.inject(chatFor("tenant-a", "seaglass-alpha-free"))).statusCode).toBe(200);
      expect((await app.inject(chatFor("tenant-a", "opencode/seaglass-alpha-free#high"))).statusCode).toBe(200);
      expect(runs).toBe(4);

      // Another tenant keeps the deployment-wide view.
      expect((await app.inject(chatFor("tenant-b", "opencode/mimo-v2.6-flash-free"))).statusCode).toBe(200);
      expect(runs).toBe(5);

      const anthropicDenied = await app.inject({
        method: "POST",
        url: "/v1/messages",
        headers: { authorization: "Bearer tenant-a" },
        payload: {
          model: "opencode/mimo-v2.6-flash-free",
          max_tokens: 16,
          messages: [{ role: "user", content: "hi" }],
        },
      });
      expect(anthropicDenied.statusCode).toBe(400);
      expect(anthropicDenied.json()).toMatchObject({
        type: "error",
        error: { type: "invalid_request_error" },
      });
      expect(runs).toBe(5);
    } finally {
      await app.close();
    }
  });

  it("enforces maxConcurrent per caller and releases the slot when the response closes", async () => {
    let releaseFirst: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    let markStarted: (() => void) | undefined;
    const started = new Promise<void>((resolve) => {
      markStarted = resolve;
    });
    let calls = 0;
    const policyKey = fingerprint("tenant-a");
    const ctx = createTestContext({
      config: {
        apiKeys: ["tenant-a", "tenant-b"],
        keyPolicies: { [policyKey]: { maxConcurrent: 1 } },
      },
      script: async (request) => {
        calls += 1;
        if (calls === 1) {
          markStarted?.();
          await gate;
        }
        return defaultScript(request);
      },
    });
    const app = await buildServer(ctx);
    try {
      const first = app.inject(chatFor("tenant-a"));
      await started;

      const second = await app.inject(chatFor("tenant-a"));
      expect(second.statusCode).toBe(429);
      expect(second.json().error).toMatchObject({ type: "rate_limit_error", code: "key_concurrency_exceeded" });
      expect(Number(second.headers["retry-after"])).toBeGreaterThanOrEqual(1);
      expect(calls).toBe(1);

      // A different caller has no such policy and can run concurrently.
      expect((await app.inject(chatFor("tenant-b"))).statusCode).toBe(200);
      expect(calls).toBe(2);

      releaseFirst?.();
      const firstResponse = await first;
      expect(firstResponse.statusCode).toBe(200);
      // The slot is released from the response's `close` event.
      await new Promise<void>((resolve) => setImmediate(resolve));

      expect((await app.inject(chatFor("tenant-a"))).statusCode).toBe(200);
      expect(calls).toBe(3);
    } finally {
      releaseFirst?.();
      await app.close();
    }
  });

  it("enforces token and cost budgets from ledger totals by key fingerprint and resets with DELETE /admin/usage", async () => {
    let runs = 0;
    const tokenFp = fingerprint("tenant-token");
    const costFp = fingerprint("tenant-cost");
    const ctx = createTestContext({
      config: {
        apiKeys: ["tenant-token", "tenant-cost", "tenant-free"],
        keyPolicies: {
          [tokenFp]: { tokenBudget: 100 },
          [costFp]: { costBudget: 0.5 },
        },
      },
      onRun: () => {
        runs += 1;
      },
    });
    ctx.usage.record({
      outcome: "success",
      keyFingerprint: tokenFp,
      surface: "openai.chat",
      model: "opencode/big-pickle",
      // 40 + 20 + 10 = 70 budget tokens; cache reads are accounted separately
      // and must not consume the token budget.
      usage: usageOf(40, 20, 10, 1000, 100),
    });
    ctx.usage.record({
      outcome: "success",
      keyFingerprint: costFp,
      surface: "openai.chat",
      model: "opencode/big-pickle",
      cost: 0.25,
    });
    const app = await buildServer(ctx);
    try {
      expect((await app.inject(chatFor("tenant-token"))).statusCode).toBe(200);
      expect((await app.inject(chatFor("tenant-cost"))).statusCode).toBe(200);
      expect(runs).toBe(2);

      ctx.usage.record({
        outcome: "success",
        keyFingerprint: tokenFp,
        surface: "openai.chat",
        model: "opencode/big-pickle",
        usage: usageOf(20, 10),
      });
      ctx.usage.record({
        outcome: "success",
        keyFingerprint: costFp,
        surface: "openai.chat",
        model: "opencode/big-pickle",
        cost: 0.25,
      });

      const tokenDenied = await app.inject(chatFor("tenant-token"));
      expect(tokenDenied.statusCode).toBe(429);
      expect(tokenDenied.json().error).toMatchObject({ type: "rate_limit_error", code: "key_budget_exceeded" });
      expect(tokenDenied.json().error.message).toMatch(/token budget/i);
      expect(Number(tokenDenied.headers["retry-after"])).toBeGreaterThanOrEqual(1);

      const costDenied = await app.inject(chatFor("tenant-cost"));
      expect(costDenied.statusCode).toBe(429);
      expect(costDenied.json().error).toMatchObject({ type: "rate_limit_error", code: "key_budget_exceeded" });
      expect(costDenied.json().error.message).toMatch(/cost budget/i);
      expect(Number(costDenied.headers["retry-after"])).toBeGreaterThanOrEqual(1);
      expect(runs).toBe(2);

      expect((await app.inject(chatFor("tenant-free"))).statusCode).toBe(200);
      expect(runs).toBe(3);

      // An admission rejection must not be cached as an idempotent terminal
      // response: after the reset the same key executes normally.
      const deniedWithKey = await app.inject({
        ...chatFor("tenant-token"),
        headers: { ...chatFor("tenant-token").headers, "idempotency-key": "budget-1" },
      });
      expect(deniedWithKey.statusCode).toBe(429);
      expect(deniedWithKey.headers["idempotency-replayed"]).toBeUndefined();

      const reset = await app.inject({
        method: "DELETE",
        url: "/admin/usage",
        headers: { authorization: "Bearer tenant-token" },
      });
      expect(reset.statusCode).toBe(200);
      expect(reset.json()).toMatchObject({ reset: true, cleared: 4 });

      expect((await app.inject(chatFor("tenant-token"))).statusCode).toBe(200);
      expect((await app.inject(chatFor("tenant-cost"))).statusCode).toBe(200);
      const retried = await app.inject({
        ...chatFor("tenant-token"),
        headers: { ...chatFor("tenant-token").headers, "idempotency-key": "budget-1" },
      });
      expect(retried.statusCode).toBe(200);
      expect(retried.headers["idempotency-replayed"]).toBeUndefined();
      expect(runs).toBe(6);
    } finally {
      await app.close();
    }
  });
});

// ---------------------------------------------------------------------- F-02 ---

describe("F-02 UsageLedger windows and bounded history", () => {
  const keyA = "key:aaaaaaaaaaaaaaaa";
  const keyB = "key:bbbbbbbbbbbbbbbb";

  function entry(index: number): UsageLedgerEntry {
    const table: UsageLedgerEntry[] = [
      { outcome: "success", keyFingerprint: keyA, surface: "openai.chat", model: "model-a", usage: usageOf(10, 5), cost: 0.1 },
      { outcome: "failed", keyFingerprint: keyA, surface: "openai.chat", model: "model-b", usage: usageOf(20, 0, 2) },
      { outcome: "cancelled", keyFingerprint: keyB, surface: "anthropic.messages", model: "model-a", usage: usageOf(3, 4, 1, 2, 1) },
      { outcome: "success", keyFingerprint: keyA, surface: "openai.chat", model: "model-a", usage: usageOf(7, 3, 1), cost: 0.25 },
      { outcome: "success", keyFingerprint: keyB, surface: "openai.responses", model: "model-b", usage: usageOf(1, 1), cost: 0 },
    ];
    const found = table[index];
    if (found === undefined) throw new Error(`no fixture entry ${index}`);
    return found;
  }

  it("bounds recent entries while keeping lifetime totals and filters snapshots by sinceMs", () => {
    let now = 1_000;
    const ledger = new UsageLedger({ now: () => now, maxRecentEntries: 3 });
    for (let index = 0; index < 5; index += 1) {
      now = 1_000 + index * 1_000;
      ledger.record(entry(index));
    }

    const lifetime = ledger.snapshot();
    expect(lifetime.startedAtMs).toBe(1_000);
    expect(lifetime.totals.turns).toBe(5);
    expect(lifetime.totals.succeeded).toBe(3);
    expect(lifetime.totals.failed).toBe(1);
    expect(lifetime.totals.cancelled).toBe(1);
    expect(lifetime.recent.map((item) => item.atMs)).toEqual([3_000, 4_000, 5_000]);
    expect(lifetime.recent[0]).toMatchObject({
      outcome: "cancelled",
      keyFingerprint: keyB,
      surface: "anthropic.messages",
      model: "model-a",
      at: new Date(3_000).toISOString(),
      atMs: 3_000,
    });
    expect(lifetime.window).toBeUndefined();

    const windowed = ledger.snapshot({ sinceMs: 3_500, windowMs: 1_500 });
    expect(windowed.totals).toMatchObject({
      turns: 2,
      succeeded: 2,
      failed: 0,
      cancelled: 0,
      inputTokens: 8,
      outputTokens: 4,
      reasoningTokens: 1,
      cost: 0.25,
      costReportedTurns: 2,
    });
    expect(Object.keys(windowed.byModel).sort()).toEqual(["model-a", "model-b"]);
    expect(windowed.byKey[keyA]).toMatchObject({ turns: 1, inputTokens: 7, outputTokens: 3, cost: 0.25 });
    expect(windowed.byKey[keyB]).toMatchObject({ turns: 1, inputTokens: 1, outputTokens: 1, cost: 0 });
    expect(windowed.recent.map((item) => item.atMs)).toEqual([4_000, 5_000]);
    expect(windowed.window).toEqual({
      sinceMs: 3_500,
      untilMs: 5_000,
      windowMs: 1_500,
      entries: 2,
      retainedEntries: 3,
      truncated: false,
    });

    const partial = ledger.snapshot({ sinceMs: 1_500 });
    expect(partial.totals.turns).toBe(3);
    expect(partial.window).toMatchObject({ entries: 3, retainedEntries: 3, truncated: true });

    const empty = ledger.snapshot({ sinceMs: 6_000 });
    expect(empty.totals.turns).toBe(0);
    expect(empty.byModel).toEqual({});
    expect(empty.recent).toEqual([]);
    expect(empty.window).toMatchObject({ entries: 0, truncated: false });
  });

  it("persists bounded JSONL with fingerprints only and reloads it into a new ledger", () => {
    const dir = tempDir();
    const file = path.join(dir, "usage.jsonl");
    const rawKey = "sk-super-secret-raw-key";
    let now = 10_000;
    const ledger = new UsageLedger({ now: () => now, maxRecentEntries: 3, persistPath: file });
    for (let index = 0; index < 5; index += 1) {
      now = 10_000 + index * 1_000;
      const base = entry(index);
      ledger.record({ ...base, keyFingerprint: index % 2 === 0 ? keyA : keyB });
    }
    // The raw credential was never handed to the ledger; the file must not
    // contain it even if a caller mistakenly passes one as a fingerprint.
    expect(fs.readFileSync(file, "utf8")).not.toContain(rawKey);
    const lines = fs.readFileSync(file, "utf8").trim().split("\n");
    expect(lines).toHaveLength(3);
    const parsed = lines.map((line) => JSON.parse(line) as Record<string, unknown>);
    expect(parsed.map((item) => item["atMs"])).toEqual([12_000, 13_000, 14_000]);
    expect(parsed[0]).toMatchObject({
      outcome: "cancelled",
      keyFingerprint: keyA,
      surface: "anthropic.messages",
      model: "model-a",
      at: new Date(12_000).toISOString(),
    });
    expect(fs.readdirSync(dir).filter((name) => name.includes(".tmp"))).toEqual([]);

    const restarted = new UsageLedger({ now: () => now, persistPath: file, maxRecentEntries: 3 });
    const snapshot = restarted.snapshot();
    expect(snapshot.startedAtMs).toBe(12_000);
    expect(snapshot.totals.turns).toBe(3);
    expect(snapshot.recent.map((item) => item.atMs)).toEqual([12_000, 13_000, 14_000]);
    expect(snapshot.byKey[keyA]?.turns).toBe(2);
    expect(snapshot.byKey[keyB]?.turns).toBe(1);

    now = 15_000;
    restarted.record({ ...entry(4), keyFingerprint: keyA });
    expect(fs.readFileSync(file, "utf8").trim().split("\n")).toHaveLength(3);
    expect(fs.readFileSync(file, "utf8")).toContain(`"atMs":15000`);

    expect(restarted.reset()).toBe(4);
    expect(fs.readFileSync(file, "utf8")).toBe("");
    const afterReset = new UsageLedger({ now: () => now, persistPath: file });
    expect(afterReset.snapshot().totals.turns).toBe(0);
    expect(afterReset.snapshot().recent).toEqual([]);
  });

  it("ignores malformed persisted lines and bounds the file size", () => {
    const dir = tempDir();
    const file = path.join(dir, "usage.jsonl");
    const valid = JSON.stringify({
      ...entry(0),
      at: new Date(5_000).toISOString(),
      atMs: 5_000,
    });
    fs.writeFileSync(file, `${valid}\nnot-json\n{"outcome":"success","keyFingerprint":"key:bad"}\n`);
    const loaded = new UsageLedger({ now: () => 6_000, persistPath: file });
    expect(loaded.snapshot().totals.turns).toBe(1);
    expect(loaded.snapshot().recent[0]?.atMs).toBe(5_000);

    const bounded = path.join(dir, "bounded.jsonl");
    const writer = new UsageLedger({ now: () => 1_000, persistPath: bounded, maxFileBytes: 500 });
    for (let index = 0; index < 6; index += 1) writer.record(entry(index % 5));
    const text = fs.readFileSync(bounded, "utf8");
    expect(Buffer.byteLength(text, "utf8")).toBeLessThanOrEqual(500);
    const lines = text.trim().split("\n").filter((line) => line.length > 0);
    expect(lines.length).toBeGreaterThanOrEqual(1);
    expect(lines.length).toBeLessThan(6);
    for (const line of lines) expect(() => JSON.parse(line)).not.toThrow();
  });
});

describe("F-02 admin usage windows and reset", () => {
  it("supports GET /admin/usage?windowMs= and DELETE /admin/usage behind admin auth", async () => {
    const base = createTestContext();
    let clock = Date.now() - 5_000;
    const ledger = new UsageLedger({ now: () => clock });
    ledger.record({
      outcome: "success",
      keyFingerprint: "key:1111111111111111",
      surface: "openai.chat",
      model: "old-model",
      usage: usageOf(5, 5),
      cost: 0.5,
    });
    clock = Date.now();
    ledger.record({
      outcome: "success",
      keyFingerprint: "key:2222222222222222",
      surface: "anthropic.messages",
      model: "new-model",
      usage: usageOf(2, 3, 1),
      cost: 0.25,
    });
    const ctx = { ...base, usage: ledger };
    const app = await buildServer(ctx);
    try {
      expect((await app.inject({ method: "GET", url: "/admin/usage?windowMs=1000" })).statusCode).toBe(401);
      expect((await app.inject({ method: "DELETE", url: "/admin/usage" })).statusCode).toBe(401);

      const all = await app.inject({ method: "GET", url: "/admin/usage", headers: AUTH });
      expect(all.statusCode).toBe(200);
      const allBody = all.json() as ReturnType<UsageLedger["snapshot"]>;
      expect(allBody.totals.turns).toBe(2);
      expect(allBody.recent).toHaveLength(2);
      expect(allBody.window).toBeUndefined();

      const recent = await app.inject({ method: "GET", url: "/admin/usage?windowMs=1000", headers: AUTH });
      expect(recent.statusCode).toBe(200);
      const recentBody = recent.json() as ReturnType<UsageLedger["snapshot"]>;
      expect(recentBody.totals).toMatchObject({ turns: 1, inputTokens: 2, outputTokens: 3, reasoningTokens: 1, cost: 0.25 });
      expect(recentBody.byKey["key:2222222222222222"]?.turns).toBe(1);
      expect(recentBody.byKey["key:1111111111111111"]).toBeUndefined();
      expect(recentBody.recent.map((item) => item.model)).toEqual(["new-model"]);
      expect(recentBody.window).toMatchObject({ windowMs: 1_000, entries: 1, retainedEntries: 2, truncated: false });

      for (const query of ["windowMs=abc", "windowMs=0", "windowMs=-5", "windowMs=1.5", "windowMs="]) {
        const invalid = await app.inject({ method: "GET", url: `/admin/usage?${query}`, headers: AUTH });
        expect(invalid.statusCode, query).toBe(400);
        expect(invalid.json().error).toMatchObject({ code: "invalid_request", param: "windowMs" });
      }

      const cleared = await app.inject({ method: "DELETE", url: "/admin/usage", headers: AUTH });
      expect(cleared.statusCode).toBe(200);
      expect(cleared.json()).toMatchObject({ reset: true, cleared: 2 });

      const empty = await app.inject({ method: "GET", url: "/admin/usage", headers: AUTH });
      expect(empty.statusCode).toBe(200);
      expect(empty.json()).toMatchObject({
        totals: { turns: 0, succeeded: 0, failed: 0, cancelled: 0, inputTokens: 0, outputTokens: 0, cost: 0 },
        byModel: {},
        bySurface: {},
        byKey: {},
        recent: [],
      });
      const again = await app.inject({ method: "DELETE", url: "/admin/usage", headers: AUTH });
      expect(again.json()).toMatchObject({ reset: true, cleared: 0 });
    } finally {
      await app.close();
    }
  });

  it("clears the persisted usage file on DELETE /admin/usage", async () => {
    const dir = tempDir();
    const file = path.join(dir, "usage.jsonl");
    const ledger = new UsageLedger({ persistPath: file });
    ledger.record({
      outcome: "success",
      keyFingerprint: "key:3333333333333333",
      surface: "openai.chat",
      model: MODEL,
      usage: usageOf(1, 2),
    });
    expect(fs.readFileSync(file, "utf8")).toContain("3333333333333333");
    const ctx = { ...createTestContext(), usage: ledger };
    const app = await buildServer(ctx);
    try {
      const cleared = await app.inject({ method: "DELETE", url: "/admin/usage", headers: AUTH });
      expect(cleared.statusCode).toBe(200);
      expect(cleared.json()).toMatchObject({ reset: true, cleared: 1 });
      expect(fs.readFileSync(file, "utf8")).toBe("");
      expect(new UsageLedger({ persistPath: file }).snapshot().totals.turns).toBe(0);
    } finally {
      await app.close();
    }
  });
});

// ---------------------------------------------------------------------- F-09 ---

class FakeRaw extends EventEmitter {
  statusCode = 200;
  writableFinished = false;
  readonly chunks: Buffer[] = [];
  readonly responseHeaders: Record<string, string | string[]> = { "content-type": "application/json" };

  writeHead(statusCode: number, statusMessage?: unknown, headers?: Record<string, unknown>): this {
    this.statusCode = statusCode;
    const source = typeof statusMessage === "object" && statusMessage !== null ? statusMessage : headers;
    if (source !== undefined) {
      for (const [name, value] of Object.entries(source)) {
        this.responseHeaders[name.toLowerCase()] = String(value);
      }
    }
    return this;
  }

  getHeaders(): Record<string, string | string[]> {
    return { ...this.responseHeaders };
  }

  write(chunk: unknown): boolean {
    if (chunk !== undefined && chunk !== null) {
      this.chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk), "utf8"));
    }
    return true;
  }

  end(chunk?: unknown): this {
    if (chunk !== undefined && chunk !== null) {
      this.chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk), "utf8"));
    }
    this.writableFinished = true;
    this.emit("finish");
    this.emit("close");
    return this;
  }
}

function idempotentRequest(key: string, body: unknown = CHAT) {
  return {
    method: "POST",
    routeOptions: { url: "/v1/chat/completions" },
    headers: { "idempotency-key": key },
    body,
  } as never;
}

function fakeReply(raw: FakeRaw) {
  return {
    raw,
    code(statusCode: number) {
      raw.statusCode = statusCode;
      return this;
    },
    headers(values: Record<string, string | string[]>) {
      for (const [name, value] of Object.entries(values)) {
        raw.responseHeaders[name.toLowerCase()] = value;
      }
      return this;
    },
    send(body: unknown) {
      const buffer =
        Buffer.isBuffer(body)
          ? body
          : body instanceof Uint8Array
            ? Buffer.from(body.buffer, body.byteOffset, body.byteLength)
            : Buffer.from(String(body), "utf8");
      raw.chunks.push(buffer);
      raw.end();
      return this;
    },
  } as never;
}

describe("F-09 persistent idempotency store", () => {
  it("persists only completed entries, reloads them, replays, and bounds entries and TTL", async () => {
    const dir = tempDir();
    const file = path.join(dir, "idempotency.jsonl");
    let now = 1_000_000;
    const store = new IdempotencyStore({ persistPath: file, ttlMs: 1_000, maxEntries: 2, now: () => now });

    const firstRaw = new FakeRaw();
    expect(await store.handle(idempotentRequest("one"), fakeReply(firstRaw))).toBe(false);
    // Pending entries stay process-local until the response completes.
    expect(fs.existsSync(file)).toBe(false);
    firstRaw.write("hello");
    firstRaw.end();
    expect(fs.existsSync(file)).toBe(true);
    const persisted = fs.readFileSync(file, "utf8");
    expect(persisted).not.toContain("test-key");
    expect(persisted).not.toContain("Bearer");
    expect(persisted.trim().split("\n")).toHaveLength(1);
    expect(fs.readdirSync(dir).filter((name) => name.endsWith(".tmp"))).toEqual([]);

    now += 10;
    const reloaded = new IdempotencyStore({ persistPath: file, ttlMs: 1_000, maxEntries: 2, now: () => now });
    expect(reloaded.size()).toBe(1);
    const replayRaw = new FakeRaw();
    expect(await reloaded.handle(idempotentRequest("one"), fakeReply(replayRaw))).toBe(true);
    expect(replayRaw.statusCode).toBe(200);
    expect(replayRaw.responseHeaders["idempotency-replayed"]).toBe("true");
    expect(Buffer.concat(replayRaw.chunks).toString("utf8")).toBe("hello");
    await expect(
      reloaded.handle(idempotentRequest("one", { ...CHAT, messages: [{ role: "user", content: "different" }] }), fakeReply(new FakeRaw())),
    ).rejects.toMatchObject({ status: 409, code: "idempotency_key_reused" });

    const secondRaw = new FakeRaw();
    now += 10;
    expect(await reloaded.handle(idempotentRequest("two"), fakeReply(secondRaw))).toBe(false);
    secondRaw.end("world");
    expect(fs.readFileSync(file, "utf8").trim().split("\n")).toHaveLength(2);

    const thirdRaw = new FakeRaw();
    now += 10;
    expect(await reloaded.handle(idempotentRequest("three"), fakeReply(thirdRaw))).toBe(false);
    thirdRaw.end("again");
    const bounded = fs.readFileSync(file, "utf8").trim().split("\n");
    expect(bounded).toHaveLength(2);
    expect(bounded.join("\n")).not.toContain("one");

    const afterEviction = new IdempotencyStore({ persistPath: file, ttlMs: 1_000, maxEntries: 2, now: () => now });
    expect(afterEviction.size()).toBe(2);
    const twoReplay = new FakeRaw();
    expect(await afterEviction.handle(idempotentRequest("two"), fakeReply(twoReplay))).toBe(true);
    expect(Buffer.concat(twoReplay.chunks).toString("utf8")).toBe("world");
    // "one" was evicted by the entry cap, so it executes as a new request.
    expect(await afterEviction.handle(idempotentRequest("one"), fakeReply(new FakeRaw()))).toBe(false);

    now += 5_000;
    const afterTtl = new IdempotencyStore({ persistPath: file, ttlMs: 1_000, maxEntries: 2, now: () => now });
    expect(afterTtl.size()).toBe(0);
  });

  it("never persists pending, abandoned, oversized or over-capacity responses", async () => {
    const dir = tempDir();
    const file = path.join(dir, "idempotency.jsonl");
    const store = new IdempotencyStore({ persistPath: file, maxBytes: 16, maxTotalBytes: 64 });

    const pendingRaw = new FakeRaw();
    expect(await store.handle(idempotentRequest("pending"), fakeReply(pendingRaw))).toBe(false);
    expect(fs.existsSync(file)).toBe(false);
    // An abandoned response is removed from memory and never reaches disk.
    pendingRaw.emit("close");
    expect(store.size()).toBe(0);
    expect(fs.existsSync(file)).toBe(false);

    const bigRaw = new FakeRaw();
    expect(await store.handle(idempotentRequest("big"), fakeReply(bigRaw))).toBe(false);
    bigRaw.end("x".repeat(100));
    expect(store.size()).toBe(0);
    expect(fs.existsSync(file) ? fs.readFileSync(file, "utf8") : "").toBe("");

    const okRaw = new FakeRaw();
    expect(await store.handle(idempotentRequest("ok"), fakeReply(okRaw))).toBe(false);
    okRaw.end("tiny");
    expect(fs.readFileSync(file, "utf8")).toContain("ok");
    const reloaded = new IdempotencyStore({ persistPath: file, maxBytes: 16, maxTotalBytes: 64 });
    expect(reloaded.size()).toBe(1);
    expect(fs.readdirSync(dir).filter((name) => name.endsWith(".tmp"))).toEqual([]);
  });

  it("ignores corrupt persisted lines and keeps only safe representation headers", async () => {
    const dir = tempDir();
    const file = path.join(dir, "idempotency.jsonl");
    let now = 5_000;
    const store = new IdempotencyStore({ persistPath: file, now: () => now });
    const raw = new FakeRaw();
    raw.responseHeaders["authorization"] = "Bearer leaked-secret";
    raw.responseHeaders["x-request-id"] = "req-original";
    raw.responseHeaders["content-type"] = "application/json";
    await store.handle(idempotentRequest("headers"), fakeReply(raw));
    raw.end("{}");
    const persisted = fs.readFileSync(file, "utf8");
    expect(persisted).not.toContain("leaked-secret");
    expect(persisted).not.toContain("req-original");

    fs.appendFileSync(file, "not-json\n{\"scope\":\"bad\"}\n");
    const reloaded = new IdempotencyStore({ persistPath: file, now: () => now });
    expect(reloaded.size()).toBe(1);
    const replayRaw = new FakeRaw();
    expect(await reloaded.handle(idempotentRequest("headers"), fakeReply(replayRaw))).toBe(true);
    expect(replayRaw.responseHeaders["authorization"]).toBeUndefined();
    expect(replayRaw.responseHeaders["x-request-id"]).toBeUndefined();
    expect(replayRaw.responseHeaders["content-type"]).toBe("application/json");
  });

  it("is wired through OPENCODE_IDEMPOTENCY_PATH and replays across a simulated restart", async () => {
    const dir = tempDir();
    const file = path.join(dir, "idempotency.jsonl");
    let firstRuns = 0;
    const ctx1 = createTestContext({
      config: { apiKeys: ["test-key", "other-key"], idempotencyPath: file },
      script: (request) => {
        firstRuns += 1;
        return defaultScript(request);
      },
    });
    const app1 = await buildServer(ctx1);
    let firstBody = "";
    let firstStreamBody = "";
    try {
      const first = await app1.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "restart-1" },
        payload: CHAT,
      });
      expect(first.statusCode).toBe(200);
      expect(first.headers["idempotency-replayed"]).toBeUndefined();
      firstBody = first.body;
      expect(firstRuns).toBe(1);

      const firstStream = await app1.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "restart-stream" },
        payload: { ...CHAT, stream: true },
      });
      expect(firstStream.statusCode).toBe(200);
      expect(firstStream.headers["content-type"]).toContain("text/event-stream");
      expect(firstStream.body).toContain("[DONE]");
      firstStreamBody = firstStream.body;
      expect(firstRuns).toBe(2);
    } finally {
      await app1.close();
    }
    const persisted = fs.readFileSync(file, "utf8");
    expect(persisted).not.toContain("test-key");
    expect(persisted).not.toContain("other-key");
    expect(persisted).toContain(fingerprint("test-key"));

    let secondRuns = 0;
    const ctx2 = createTestContext({
      config: { apiKeys: ["test-key", "other-key"], idempotencyPath: file },
      script: (request) => {
        secondRuns += 1;
        return defaultScript(request);
      },
    });
    const app2 = await buildServer(ctx2);
    try {
      const replay = await app2.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "restart-1", "x-request-id": "req-after-restart" },
        payload: CHAT,
      });
      expect(replay.statusCode).toBe(200);
      expect(replay.headers["idempotency-replayed"]).toBe("true");
      expect(replay.headers["x-request-id"]).toBe("req-after-restart");
      expect(replay.body).toBe(firstBody);
      expect(secondRuns).toBe(0);

      const streamReplay = await app2.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "restart-stream" },
        payload: { ...CHAT, stream: true },
      });
      expect(streamReplay.statusCode).toBe(200);
      expect(streamReplay.headers["content-type"]).toContain("text/event-stream");
      expect(streamReplay.headers["idempotency-replayed"]).toBe("true");
      expect(streamReplay.body).toBe(firstStreamBody);
      expect(secondRuns).toBe(0);

      const conflict = await app2.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "restart-1" },
        payload: { ...CHAT, messages: [{ role: "user", content: "different" }] },
      });
      expect(conflict.statusCode).toBe(409);
      expect(conflict.json().error.code).toBe("idempotency_key_reused");
      expect(secondRuns).toBe(0);

      const otherCaller = await app2.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { authorization: "Bearer other-key", "idempotency-key": "restart-1" },
        payload: CHAT,
      });
      expect(otherCaller.statusCode).toBe(200);
      expect(otherCaller.headers["idempotency-replayed"]).toBeUndefined();
      expect(secondRuns).toBe(1);
    } finally {
      await app2.close();
    }
  });
});
