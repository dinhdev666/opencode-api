/**
 * Unit tests for the OpenAI-compatible model listing surface.
 */
import { describe, expect, it } from "vitest";
import { createLogger } from "../src/logger.js";
import { buildServer } from "../src/server.js";
import type { OpencodeClient } from "../src/upstream/client.js";
import { ModelRegistry } from "../src/upstream/models.js";
import type { OpencodeAgentInfo } from "../src/types/opencode.js";
import { createTestContext, defaultModels, testConfig } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };

interface ModelEntry {
  id: string;
  object: string;
  created: number;
  owned_by: string;
  name: string;
  context_length: number;
  max_output_tokens: number;
  capabilities: { tools: boolean; input: string[]; output: string[]; temperature: boolean };
  reasoning: { supported: boolean; efforts: string[]; default_effort: string | null };
  status: string;
  enabled: boolean;
}

describe("GET /v1/models", () => {
  it("returns the OpenAI list shape, sorted by canonical id", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({ method: "GET", url: "/v1/models", headers: AUTH });

    expect(response.statusCode).toBe(200);
    const body = response.json() as { object: string; data: ModelEntry[] };
    expect(body.object).toBe("list");

    const ids = body.data.map((entry) => entry.id);
    expect(ids).toEqual([...ids].sort());
    expect(ids).toContain("opencode/deepseek-v4.1-flash-free");
    expect(body.data).toHaveLength(5);

    await app.close();
  });

  it("exposes capability, limit and reasoning extensions per entry", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({ method: "GET", url: "/v1/models", headers: AUTH });
    const body = response.json() as { data: ModelEntry[] };

    const deepseek = body.data.find((entry) => entry.id === "opencode/deepseek-v4.1-flash-free");
    expect(deepseek).toBeDefined();
    expect(deepseek).toMatchObject({
      object: "model",
      owned_by: "opencode",
      name: "DeepSeek V4.1 Flash Free",
      context_length: 200_000,
      max_output_tokens: 8192,
      status: "active",
      enabled: true,
    });
    expect(deepseek?.capabilities).toEqual({
      tools: true,
      input: ["text", "image"],
      output: ["text"],
      temperature: true,
    });
    expect(deepseek?.reasoning).toEqual({
      supported: true,
      efforts: ["low", "high", "max"],
      default_effort: "high",
    });
    expect(deepseek?.created).toBeGreaterThan(0);

    const bigPickle = body.data.find((entry) => entry.id === "opencode/big-pickle");
    expect(bigPickle?.reasoning).toEqual({ supported: false, efforts: [], default_effort: null });
    expect(bigPickle?.max_output_tokens).toBe(8192);

    const seaglass = body.data.find((entry) => entry.id === "opencode/seaglass-alpha-free");
    expect(seaglass?.reasoning.efforts).toEqual(["minimal", "low", "medium", "high", "xhigh", "max"]);
    expect(seaglass?.reasoning.default_effort).toBe("medium");
    expect(seaglass?.context_length).toBe(1_048_576);

    await app.close();
  });

  it("forces a catalogue refresh with ?refresh=1", async () => {
    const ctx = createTestContext();
    const forces: Array<boolean | undefined> = [];
    const catalog = ctx.models.catalog.bind(ctx.models);
    ctx.models.catalog = async (force?: boolean) => {
      forces.push(force);
      return catalog(force);
    };

    const app = await buildServer(ctx);
    await app.inject({ method: "GET", url: "/v1/models", headers: AUTH });
    expect(forces.at(-1)).toBe(false);

    await app.inject({ method: "GET", url: "/v1/models?refresh=1", headers: AUTH });
    expect(forces.at(-1)).toBe(true);

    await app.close();
  });

  it("requires authentication", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({ method: "GET", url: "/v1/models" });
    expect(response.statusCode).toBe(401);
    await app.close();
  });
});

describe("ModelRegistry catalogue loading", () => {
  function registry(client: Partial<OpencodeClient>, overrides: Partial<ReturnType<typeof testConfig>> = {}): ModelRegistry {
    const config = testConfig({ modelCacheTtlMs: 60_000, ...overrides });
    return new ModelRegistry(client as unknown as OpencodeClient, config, createLogger(config));
  }

  const agent: OpencodeAgentInfo = { id: "build", name: "Build", mode: "primary", hidden: false, request: {} };

  it("retries the model list when a cold server reports none", async () => {
    const models = defaultModels();
    let calls = 0;
    const reg = registry({
      listModels: async () => {
        calls += 1;
        return calls === 1 ? [] : models;
      },
      listProviders: async () => [],
      listAgents: async () => [agent],
    });

    // `opencode serve` answers the first /api/model before its providers are
    // registered; the old code cached that empty list for the whole TTL and
    // every request failed with model_not_found.
    const catalog = await reg.catalog();
    expect(calls).toBeGreaterThan(1);
    expect(catalog.models).toHaveLength(models.length);
  });

  it("does not cache an empty catalogue", async () => {
    let calls = 0;
    const reg = registry({
      listModels: async () => {
        calls += 1;
        return [];
      },
      listProviders: async () => [],
      listAgents: async () => [],
    });

    expect((await reg.catalog()).models).toHaveLength(0);
    expect(reg.cached).toBeUndefined();

    const callsAfterFirst = calls;
    await reg.catalog();
    expect(calls).toBeGreaterThan(callsAfterFirst);
  });

  it("keeps the previous catalogue when a forced refresh returns no models", async () => {
    const models = defaultModels();
    let current: typeof models = models;
    let calls = 0;
    const reg = registry({
      listModels: async () => {
        calls += 1;
        return current;
      },
      listProviders: async () => [],
      listAgents: async () => [agent],
    });

    // Warm the cache with a good catalogue.
    expect((await reg.catalog()).models).toHaveLength(models.length);
    expect(reg.cached?.models).toHaveLength(models.length);

    // A forced refresh (GET /v1/models?refresh=1, POST /admin/models/refresh)
    // answers empty: the documented cold-start blip must not discard the good
    // catalogue, but the caller still sees the real (empty) answer.
    current = [];
    const refreshed = await reg.catalog(true);
    expect(refreshed.models).toHaveLength(0);
    expect(calls).toBeGreaterThan(1);

    expect(reg.cached?.models).toHaveLength(models.length);
    const resolved = await reg.resolve("opencode/big-pickle");
    expect(resolved.modelID).toBe("big-pickle");
  });

  it("keeps the previous catalogue when an expired refresh returns no models", async () => {
    const models = defaultModels();
    let current: typeof models = models;
    const reg = registry(
      {
        listModels: async () => current,
        listProviders: async () => [],
        listAgents: async () => [agent],
      },
      { modelCacheTtlMs: 1 },
    );

    expect((await reg.catalog()).models).toHaveLength(models.length);

    // Let the cached entry expire and answer empty. Before the fix the refresh
    // stored `undefined`, so nothing was left for the next request to fall back
    // on and every model call failed with `model_not_found`.
    await new Promise((resolve) => setTimeout(resolve, 10));
    current = [];
    const refreshed = await reg.catalog(true);
    expect(refreshed.models).toHaveLength(0);
    expect(reg.cached?.models).toHaveLength(models.length);
  });

  it("still retries an empty agent list", async () => {
    let agentCalls = 0;
    const reg = registry({
      listModels: async () => defaultModels(),
      listProviders: async () => [],
      listAgents: async () => {
        agentCalls += 1;
        return agentCalls === 1 ? [] : [agent];
      },
    });

    expect((await reg.catalog()).agents).toHaveLength(1);
  });
});

describe("GET /v1/models/:id", () => {
  it("returns a single entry with the full capability block for a bare id", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({ method: "GET", url: "/v1/models/big-pickle", headers: AUTH });

    expect(response.statusCode).toBe(200);
    const entry = response.json() as ModelEntry;
    expect(entry.id).toBe("opencode/big-pickle");
    expect(entry.object).toBe("model");
    expect(entry.capabilities).toEqual({ tools: true, input: ["text"], output: ["text"], temperature: true });
    expect(entry.reasoning).toEqual({ supported: false, efforts: [], default_effort: null });

    await app.close();
  });

  it("accepts the canonical provider/model form", async () => {
    const app = await buildServer(createTestContext());

    const encoded = await app.inject({ method: "GET", url: "/v1/models/opencode%2Fbig-pickle", headers: AUTH });
    expect(encoded.statusCode).toBe(200);
    expect((encoded.json() as ModelEntry).id).toBe("opencode/big-pickle");

    const plain = await app.inject({ method: "GET", url: "/v1/models/opencode/big-pickle", headers: AUTH });
    expect(plain.statusCode).toBe(200);
    expect((plain.json() as ModelEntry).id).toBe("opencode/big-pickle");

    await app.close();
  });

  it("maps an unknown model to 404 model_not_found", async () => {
    const app = await buildServer(createTestContext());
    const response = await app.inject({ method: "GET", url: "/v1/models/opencode/does-not-exist", headers: AUTH });

    expect(response.statusCode).toBe(404);
    const body = response.json() as { error: { type: string; code: string; param: string } };
    expect(body.error.code).toBe("model_not_found");
    expect(body.error.param).toBe("model");
    expect(body.error.type).toBe("invalid_request_error");

    await app.close();
  });
});
