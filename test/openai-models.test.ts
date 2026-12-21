/**
 * Unit tests for the OpenAI-compatible model listing surface.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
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

  it("reports an empty ladder for a model whose only variant is none", async () => {
    // `supported: false` promises `efforts: []` and `default_effort: null`; the
    // `none` variant used to be listed as an effort and named the default.
    const ctx = createTestContext({
      models: [
        {
          id: "none-only",
          modelID: "none-only",
          providerID: "opencode",
          canonical: "opencode",
          type: "chat",
          name: "None Only",
          capabilities: { tools: true, input: ["text"], output: ["text"], temperature: true },
          variants: [{ id: "none" }],
          time: { released: 0 },
          cost: [],
          status: "active",
          enabled: true,
          limit: { context: 1_000, output: 100 },
        },
      ],
    });
    const app = await buildServer(ctx);

    const response = await app.inject({ method: "GET", url: "/v1/models/none-only", headers: AUTH });
    expect(response.statusCode).toBe(200);
    expect((response.json() as ModelEntry).reasoning).toEqual({
      supported: false,
      efforts: [],
      default_effort: null,
    });

    await app.close();
  });

  it("does not advertise reasoning for a default-only variant list", async () => {
    // `normaliseEffort("default")` maps to `medium`, so a catalogue entry whose
    // only variant is the literal `default` used to report
    // `reasoning.supported: true` with `efforts: ["medium"]` even though
    // `resolveVariant()` refuses reasoning for that model. `default` is not an
    // effort and must be skipped before normalisation.
    const make = (id: string, variants: string[]) => ({
      id,
      modelID: id,
      providerID: "opencode",
      canonical: "opencode",
      type: "chat",
      name: id,
      capabilities: { tools: true, input: ["text"], output: ["text"], temperature: true },
      variants: variants.map((variant) => ({ id: variant })),
      time: { released: 0 },
      cost: [],
      status: "active",
      enabled: true,
      limit: { context: 1_000, output: 100 },
    });
    const ctx = createTestContext({
      models: [make("default-only", ["default"]), make("default-and-none", ["default", "none"]), make("default-and-high", ["default", "high"])],
    });
    const app = await buildServer(ctx);

    const list = await app.inject({ method: "GET", url: "/v1/models", headers: AUTH });
    expect(list.statusCode).toBe(200);
    const entries = (list.json() as { data: ModelEntry[] }).data;

    for (const id of ["default-only", "default-and-none"]) {
      const entry = entries.find((candidate) => candidate.id === `opencode/${id}`);
      expect(entry?.reasoning, id).toEqual({ supported: false, efforts: [], default_effort: null });
    }

    const withHigh = entries.find((candidate) => candidate.id === "opencode/default-and-high");
    expect(withHigh?.reasoning).toEqual({ supported: true, efforts: ["high"], default_effort: "high" });

    // The single-entry endpoint renders the same extension as the list.
    const single = await app.inject({ method: "GET", url: "/v1/models/default-only", headers: AUTH });
    expect(single.statusCode).toBe(200);
    expect((single.json() as ModelEntry).reasoning).toEqual({
      supported: false,
      efforts: [],
      default_effort: null,
    });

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

describe("ModelRegistry catalogue retention after an empty answer", () => {
  const agent: OpencodeAgentInfo = { id: "build", name: "Build", mode: "primary", hidden: false, request: {} };

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("stops serving a retained catalogue once the TTL elapsed since the first empty answer", async () => {
    const models = defaultModels();
    // Only `Date.now()` is controlled: `#retryEmpty()`'s 250/750 ms retries run
    // for real, which is why every assertion below happens after its await.
    const now = { value: 1_000_000 };
    vi.spyOn(Date, "now").mockImplementation(() => now.value);

    let current: typeof models = models;
    const config = testConfig({ modelCacheTtlMs: 1_000 });
    const reg = new ModelRegistry(
      {
        listModels: async () => current,
        listProviders: async () => [],
        listAgents: async () => [agent],
      } as unknown as OpencodeClient,
      config,
      createLogger(config),
    );

    // Warm the cache with a good catalogue. `modelCacheTtlMs` is 1 s, so the
    // first empty answer below has to land inside that window to be retained.
    expect((await reg.catalog()).models).toHaveLength(models.length);

    // The upstream is permanently empty from now on. Each answer inside the
    // grace window keeps the retained catalogue and rewrites `fetchedAt`, which
    // used to push the expiry out forever: `/ready` stayed ready, `/v1/models`
    // kept listing dead models and `resolve()` kept succeeding.
    current = [];
    now.value = 1_000_500;
    expect((await reg.catalog(true)).models).toHaveLength(0);

    // Still inside the TTL window that the first empty answer started.
    now.value = 1_000_501;
    expect((await reg.catalog(true)).models).toHaveLength(0);
    expect(await reg.list()).toHaveLength(models.length);

    // Still inside it one TTL later: the retained catalogue is only masked for
    // one window measured from the first empty answer, so it is not dropped just
    // because a later empty answer rewrote `fetchedAt`.
    now.value = 1_000_999;
    expect((await reg.catalog(true)).models).toHaveLength(0);
    expect(await reg.list()).toHaveLength(models.length);

    // Once that window elapsed the retained catalogue is gone and `/ready`,
    // `/v1/models` and `resolve()` follow. This is what used to never happen:
    // each empty answer rewrote `fetchedAt` without any bound, so the stale
    // catalogue was renewed forever.
    now.value = 1_001_501;
    expect((await reg.catalog(true)).models).toHaveLength(0);
    expect(await reg.list()).toEqual([]);
    expect(reg.cached?.models).toHaveLength(0);
    await expect(reg.resolve("opencode/big-pickle")).rejects.toMatchObject({ code: "model_not_found" });
  });

  it("clears the empty-answer age when a non-empty answer arrives", async () => {
    const models = defaultModels();
    const now = { value: 1_000_000 };
    vi.spyOn(Date, "now").mockImplementation(() => now.value);

    let current: typeof models = [];
    const config = testConfig({ modelCacheTtlMs: 1_000 });
    const reg = new ModelRegistry(
      {
        listModels: async () => current,
        listProviders: async () => [],
        listAgents: async () => [agent],
      } as unknown as OpencodeClient,
      config,
      createLogger(config),
    );

    // First answer is empty: there is nothing to retain and no retention clock.
    expect((await reg.catalog()).models).toHaveLength(0);
    expect(reg.cached).toBeUndefined();

    // A recovery must restart every clock, not inherit the previous empty answer.
    current = models;
    now.value = 3_000;
    expect((await reg.catalog()).models).toHaveLength(models.length);

    current = [];
    now.value = 4_000;
    expect((await reg.catalog(true)).models).toHaveLength(0);
    expect(await reg.list()).toHaveLength(models.length);

    // The window restarted with the *second* empty answer (and the recovery in
    // between cleared the previous age), so half a TTL later the catalogue is
    // still retained. Measuring from the first empty answer would have dropped
    // it here.
    now.value = 4_500;
    expect((await reg.catalog(true)).models).toHaveLength(0);
    expect(await reg.list()).toHaveLength(models.length);

    // Past the restarted window it is dropped again.
    now.value = 5_501;
    expect((await reg.catalog(true)).models).toHaveLength(0);
    expect(await reg.list()).toEqual([]);
  });
});
describe("OPENCODE_ALLOWED_MODELS", () => {
  function registry(overrides: Partial<ReturnType<typeof testConfig>> = {}): ModelRegistry {
    const config = testConfig({ modelCacheTtlMs: 60_000, ...overrides });
    return new ModelRegistry(
      {
        listModels: async () => defaultModels(),
        listProviders: async () => [],
        listAgents: async () => [],
      } as unknown as OpencodeClient,
      config,
      createLogger(config),
    );
  }

  it("resolves a model on the list and rejects one that is not with 400 model_disabled", async () => {
    const reg = registry({ allowedModels: ["opencode/big-pickle"] });

    const resolved = await reg.resolve("opencode/big-pickle");
    expect(resolved.modelID).toBe("big-pickle");

    // The existing `model_disabled` shape is reused: a surface renders it as a
    // 400 naming `model`, and it is raised before any session is created.
    await expect(reg.resolve("opencode/seaglass-alpha-free")).rejects.toMatchObject({
      status: 400,
      code: "model_disabled",
      param: "model",
    });
  });

  it("accepts a bare id and an alias that is on the list", async () => {
    const reg = registry({
      allowedModels: ["big-pickle", "gpt-4o"],
      modelAliases: { "gpt-4o": "opencode/big-pickle", claude: "opencode/seaglass-alpha-free" },
    });

    expect((await reg.resolve("big-pickle")).canonical).toBe("opencode/big-pickle");
    // The alias name itself is on the list, so the alias resolves.
    expect((await reg.resolve("gpt-4o")).canonical).toBe("opencode/big-pickle");
    // Naming an alias also permits the model it resolves to, so the listing and
    // `resolve()` agree about what this deployment serves.
    expect((await reg.resolve("opencode/big-pickle")).canonical).toBe("opencode/big-pickle");
    // An alias the list does not name (and whose target is not listed) stays out.
    await expect(reg.resolve("claude")).rejects.toMatchObject({ code: "model_disabled", param: "model" });
  });

  it("allows every model when the list is empty", async () => {
    const reg = registry({ allowedModels: [] });
    expect((await reg.resolve("opencode/seaglass-alpha-free")).modelID).toBe("seaglass-alpha-free");
  });

  it("lists only the allowed set and refuses the rest before the runner runs", async () => {
    const runs: string[] = [];
    const ctx = createTestContext({
      config: {
        allowedModels: ["opencode/big-pickle"],
        modelAliases: { "gpt-4o": "opencode/big-pickle" },
      },
      onRun: (request) => runs.push(request.model),
    });
    const app = await buildServer(ctx);

    const list = await app.inject({ method: "GET", url: "/v1/models", headers: AUTH });
    expect(list.statusCode).toBe(200);
    expect((list.json() as { data: ModelEntry[] }).data.map((entry) => entry.id)).toEqual([
      "opencode/big-pickle",
    ]);

    const allowed = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: "opencode/big-pickle", messages: [{ role: "user", content: "Hi" }] },
    });
    expect(allowed.statusCode).toBe(200);

    const aliased = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: "gpt-4o", messages: [{ role: "user", content: "Hi" }] },
    });
    expect(aliased.statusCode).toBe(200);
    expect(runs).toHaveLength(2);

    const rejected = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: AUTH,
      payload: { model: "opencode/seaglass-alpha-free", messages: [{ role: "user", content: "Hi" }] },
    });
    expect(rejected.statusCode).toBe(400);
    const body = rejected.json() as { error: { type: string; code: string; param: string } };
    expect(body.error.type).toBe("invalid_request_error");
    expect(body.error.code).toBe("model_disabled");
    expect(body.error.param).toBe("model");
    // Resolution refuses the model before the completion runner is reached, so a
    // rejected request creates no upstream session and costs nothing.
    expect(runs).toHaveLength(2);

    await app.close();
  });

  it("answers 404 for a model the listing does not show", async () => {
    const ctx = createTestContext({ config: { allowedModels: ["opencode/big-pickle"] } });
    const app = await buildServer(ctx);

    const allowed = await app.inject({ method: "GET", url: "/v1/models/big-pickle", headers: AUTH });
    expect(allowed.statusCode).toBe(200);
    expect((allowed.json() as ModelEntry).id).toBe("opencode/big-pickle");

    // `GET /v1/models/{id}` promises "one entry in exactly the same shape as a
    // member of the list", so a filtered model must not be rendered here either.
    const filtered = await app.inject({
      method: "GET",
      url: "/v1/models/opencode/seaglass-alpha-free",
      headers: AUTH,
    });
    expect(filtered.statusCode).toBe(404);
    expect((filtered.json() as { error: { code: string } }).error.code).toBe("model_not_found");

    await app.close();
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
