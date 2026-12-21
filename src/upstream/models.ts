/**
 * Model registry: resolves caller-supplied model names against the models the
 * OpenCode server actually exposes, caches their capabilities and remembers a
 * bounded per-model health cooldown for fallback selection.
 */
import type { Config } from "../config.js";
import { ApiError } from "../errors.js";
import type { Logger } from "../logger.js";
import type { OpencodeAgentInfo, OpencodeModelInfo, OpencodeProviderInfo } from "../types/opencode.js";
import type { OpencodeClient } from "./client.js";
import {
  ModelHealthRegistry,
  type ModelFailureLike,
  type ModelHealthEntry,
  type ModelHealthOptions,
  type ModelHealthSnapshot,
} from "./health.js";

export interface ResolvedModel {
  /** Canonical `provider/model` identifier. */
  canonical: string;
  providerID: string;
  modelID: string;
  /** Explicit variant requested through `model#variant`. */
  variant?: string;
  info?: OpencodeModelInfo;
}

export interface ModelCatalog {
  models: OpencodeModelInfo[];
  providers: OpencodeProviderInfo[];
  agents: OpencodeAgentInfo[];
  fetchedAt: number;
}

export interface ModelRegistryOptions {
  /** Deterministic clock for the per-model health circuit breaker. */
  now?: () => number;
  /** Override the circuit breaker's cooldown and entry bound. */
  health?: Omit<ModelHealthOptions, "now">;
}

const DEFAULT_VARIANT = "default";

export class ModelRegistry {
  readonly #client: OpencodeClient;
  readonly #config: Config;
  readonly #log: Logger;
  readonly #health: ModelHealthRegistry;

  #catalog?: ModelCatalog;
  #inFlight?: Promise<ModelCatalog>;
  /** A forced refresh waiting for the load that was already running. */
  #queuedForce?: Promise<ModelCatalog>;
  /**
   * When the upstream first answered with no models while a catalogue was being
   * retained.
   *
   * A single empty answer must not discard a good catalogue (the server reports
   * readiness before its providers register), but a catalogue retained forever
   * would keep `/ready` ready and `/v1/models` listing models the upstream no
   * longer serves. The age of this timestamp bounds the retention: once the TTL
   * has elapsed since the first empty answer the retained catalogue is dropped
   * and the real empty answer is cached. Cleared by any non-empty answer.
   */
  #emptySince?: number;

  constructor(client: OpencodeClient, config: Config, log: Logger, options: ModelRegistryOptions = {}) {
    this.#client = client;
    this.#config = config;
    this.#log = log;
    this.#health = new ModelHealthRegistry({
      ...options.health,
      ...(options.now === undefined ? {} : { now: options.now }),
    });
  }

  /** True unless the model is inside a recorded rate-limit/overload cooldown. */
  isModelHealthy(model: string): boolean {
    return this.#health.isHealthy(model);
  }

  /** Remember a retryable provider/model failure; non-retryable errors are ignored. */
  recordModelFailure(model: string, error: ModelFailureLike): boolean {
    return this.#health.recordFailure(model, error);
  }

  /** Clear a model's cooldown after it answers successfully. */
  recordModelSuccess(model: string): void {
    this.#health.recordSuccess(model);
  }

  /** Current health of one tracked model, if it has any recorded outcome. */
  modelHealth(model: string): ModelHealthEntry | undefined {
    return this.#health.entry(model);
  }

  /** Read-only health state for `GET /admin/models`. */
  healthSnapshot(): ModelHealthSnapshot {
    return this.#health.snapshot();
  }

  get cached(): ModelCatalog | undefined {
    return this.#catalog === undefined ? undefined : this.#visible(this.#catalog);
  }

  /**
   * The catalogue a caller may use.
   *
   * `OPENCODE_ALLOWED_MODELS` is applied here as well as in `resolve()`, so a
   * model that resolution then refuses is never offered by `GET /v1/models`
   * (nor counted as usable by `/ready`, which reads `cached`). With no list
   * configured the cached catalogue is returned unchanged.
   */
  async catalog(force = false): Promise<ModelCatalog> {
    return this.#visible(await this.#loadCatalog(force));
  }

  async #loadCatalog(force = false): Promise<ModelCatalog> {
    if (!force && this.#catalog && Date.now() - this.#catalog.fetchedAt < this.#config.modelCacheTtlMs) {
      return this.#catalog;
    }
    if (this.#inFlight) {
      if (!force) return this.#inFlight;
      // A forced refresh must not join the older load: the caller explicitly
      // asked for data fetched after this instant. Queue one fresh load behind
      // the in-flight one; concurrent forced callers share that queued load.
      if (this.#queuedForce) return this.#queuedForce;
      let queued: Promise<ModelCatalog>;
      queued = this.#inFlight.catch(() => undefined).then(() => {
        if (this.#queuedForce === queued) this.#queuedForce = undefined;
        return this.#loadCatalog(true);
      });
      this.#queuedForce = queued;
      return queued;
    }

    let started: Promise<ModelCatalog>;
    started = this.#runLoad().finally(() => {
      if (this.#inFlight === started) this.#inFlight = undefined;
    });
    this.#inFlight = started;
    return started;
  }

  async #runLoad(): Promise<ModelCatalog> {
    const [models, providers, agents] = await Promise.all([
      this.#client.listModels(),
      this.#client.listProviders().catch(() => [] as OpencodeProviderInfo[]),
      this.#client.listAgents().catch(() => [] as OpencodeAgentInfo[]),
    ]);
    // A freshly started OpenCode server reports readiness before its providers
    // and built-in agents are registered, so the first `/api/model`,
    // `/api/provider` or `/api/agent` call can answer an empty list. Retry all
    // three briefly instead of caching that answer for the whole TTL.
    const settled = await this.#retryEmpty(models, agents, providers);
    const catalog: ModelCatalog = {
      models: settled.models,
      providers: settled.providers,
      agents: settled.agents,
      fetchedAt: Date.now(),
    };
      // An empty model list is never a usable catalogue: do not cache it, so the
      // next request picks the models up as soon as the provider registers them
      // (previously every request failed with `model_not_found` for the full
      // cache TTL). A single empty answer — a forced refresh
      // (`GET /v1/models?refresh=1`, `POST /admin/models/refresh`) or a TTL
      // expiry, both of which bypass the cache — must not discard a good
      // catalogue either: keep the previous one for a bounded grace window,
      // while still returning the real (empty) answer to the caller. One
      // transient upstream hiccup otherwise turned every model call into
      // `404 model_not_found` until a non-empty answer happened to load.
      if (catalog.models.length > 0) {
        this.#catalog = catalog;
        this.#emptySince = undefined;
        this.#log.debug(
          { models: catalog.models.length, agents: catalog.agents.length },
          "refreshed model catalog",
        );
      } else if (this.#catalog) {
        // Age of the retention window, anchored on the last empty answer. A
        // permanently empty upstream is masked for one TTL; a *repeated* empty
        // answer inside that window re-anchors it, so two consecutive polls
        // never drop the catalogue between them. A cold start with nothing to
        // fall back on is not tracked here at all: it keeps retrying on every
        // request instead of serving an empty catalogue for a whole TTL.
        this.#emptySince ??= catalog.fetchedAt;
        if (catalog.fetchedAt - this.#emptySince < this.#config.modelCacheTtlMs) {
          // Refresh the retained catalogue's timestamp: every request would
          // otherwise see the entry as expired, re-read the empty answer and pay
          // `#retryEmpty()` again while the provider is still cold.
          this.#catalog = { ...this.#catalog, fetchedAt: catalog.fetchedAt };
          this.#log.warn(
            { agents: catalog.agents.length, retained: this.#catalog.models.length },
            "OpenCode reported no models; keeping the previous catalogue",
          );
        } else {
          // Past the grace window the real answer becomes the catalogue, so
          // `/ready`, `/v1/models` and `resolve()` stop reporting models the
          // upstream no longer serves. The clock restarts so the retained
          // catalogue can still cover the next window if the upstream recovers
          // and goes empty again.
          this.#catalog = catalog;
          this.#emptySince = catalog.fetchedAt;
          this.#log.warn(
            { agents: catalog.agents.length },
            "OpenCode reported no models; dropping the retained catalogue",
          );
        }
      } else {
        this.#log.warn(
          { agents: catalog.agents.length },
          "OpenCode reported no models; the catalogue will be retried on the next request",
        );
      }
    return catalog;
  }

  /**
   * Re-read the parts of the catalogue that can arrive empty right after the
   * server starts.
   *
   * All three lists are retried independently, with short delays, so a cold
   * start costs at most about a second before the caller sees the real answer.
   */
  async #retryEmpty(
    models: OpencodeModelInfo[],
    agents: OpencodeAgentInfo[],
    providers: OpencodeProviderInfo[],
  ): Promise<{ models: OpencodeModelInfo[]; agents: OpencodeAgentInfo[]; providers: OpencodeProviderInfo[] }> {
    let currentModels = models;
    let currentAgents = agents;
    let currentProviders = providers;

    for (const delayMs of [250, 750]) {
      if (currentModels.length > 0 && currentAgents.length > 0 && currentProviders.length > 0) break;
      // The timer is unref'd: a cold-start retry must never hold the event loop
      // open once shutdown has begun.
      await new Promise((resolve) => {
        setTimeout(resolve, delayMs).unref();
      });

      if (currentModels.length === 0) {
        try {
          currentModels = await this.#client.listModels();
        } catch {
          /* keep retrying */
        }
      }
      if (currentAgents.length === 0) {
        try {
          currentAgents = await this.#client.listAgents();
        } catch {
          /* keep retrying */
        }
      }
      if (currentProviders.length === 0) {
        try {
          currentProviders = await this.#client.listProviders();
        } catch {
          /* keep retrying */
        }
      }
    }

    return { models: currentModels, agents: currentAgents, providers: currentProviders };
  }

  async list(): Promise<OpencodeModelInfo[]> {
    return (await this.catalog()).models;
  }

  async agents(): Promise<OpencodeAgentInfo[]> {
    return (await this.catalog()).agents;
  }

  async providers(): Promise<OpencodeProviderInfo[]> {
    return (await this.catalog()).providers;
  }

  /**
   * Find an exact model record by canonical id, bare id, or alias.
   *
   * A model outside `OPENCODE_ALLOWED_MODELS` is deliberately not "found" here:
   * `GET /v1/models/{id}` falls back to `find()` when `resolve()` refuses a
   * disabled model, and it must not render an entry the listing filtered out.
   */
  async find(name: string): Promise<OpencodeModelInfo | undefined> {
    const info = await this.#findRaw(name);
    if (info === undefined) return undefined;
    return this.#isModelAllowed(info) ? info : undefined;
  }

  async #findRaw(name: string): Promise<OpencodeModelInfo | undefined> {
    const { models } = await this.#loadCatalog();
    const target = this.#applyAlias(name);
    const bare = target.includes("/") ? target.slice(target.indexOf("/") + 1) : target;
    return (
      models.find((model) => `${model.providerID}/${model.modelID}` === target) ??
      models.find((model) => model.id === target) ??
      models.find((model) => model.modelID === bare) ??
      models.find((model) => model.modelID === bare.split("#")[0]) ??
      models.find(
        (model) =>
          typeof model.name === "string" && model.name.toLowerCase() === bare.toLowerCase(),
      )
    );
  }

  /**
   * Resolve a caller-supplied model string into provider/model/variant.
   *
   * Accepted forms deliberately mirror the OpenCode CLI:
   * `provider/model`, `model`, `provider/model#variant`, `model#variant`.
   */
  async resolve(name: string): Promise<ResolvedModel> {
    const aliased = this.#applyAlias(name);
    const hashIndex = aliased.lastIndexOf("#");
    const hasVariant = hashIndex > 0;
    const base = hasVariant ? aliased.slice(0, hashIndex) : aliased;
    const variant = hasVariant ? aliased.slice(hashIndex + 1) : undefined;

    const info = await this.#findRaw(base);
    if (!info) {
      throw ApiError.notFound(
        `Model '${name}' was not found. Call GET /v1/models for the list of available models.`,
        { code: "model_not_found", param: "model" },
      );
    }
    // The deployment allow-list is checked on the alias-resolved record, before a
    // variant is selected and long before a session exists, so a model this
    // deployment refuses costs no upstream work. The existing `model_disabled`
    // code and `param` are reused so every surface keeps one error shape.
    if (!this.#isModelAllowed(info)) {
      throw ApiError.badRequest(`Model '${info.modelID}' is not allowed on this deployment.`, {
        code: "model_disabled",
        param: "model",
      });
    }
    if (!info.enabled) {
      throw ApiError.badRequest(`Model '${info.modelID}' is disabled in this OpenCode installation.`, {
        code: "model_disabled",
        param: "model",
      });
    }

    const resolved: ResolvedModel = {
      canonical: `${info.providerID}/${info.modelID}`,
      providerID: info.providerID,
      modelID: info.modelID,
      info,
    };
    if (variant !== undefined) resolved.variant = variant;
    return resolved;
  }

  /** Variant ids supported by a model, `default` always included. */
  variantsOf(info: OpencodeModelInfo | undefined): string[] {
    const ids = new Set<string>([DEFAULT_VARIANT]);
    const variants = Array.isArray(info?.variants) ? info.variants : [];
    for (const variant of variants) {
      if (variant !== null && typeof variant === "object" && typeof variant.id === "string" && variant.id.length > 0) {
        ids.add(variant.id);
      }
    }
    return [...ids];
  }

  /** True when the model accepts the given input modality (`image`, `audio`, ...). */
  supportsInput(info: OpencodeModelInfo | undefined, modality: string): boolean {
    if (!info) return true; // unknown models are not pre-emptively rejected
    // The catalogue is validated on load, but a registry built around a stub
    // client can still carry an entry without `capabilities`; never throw from a
    // media check.
    if (!Array.isArray(info.capabilities?.input)) return false;
    return info.capabilities.input.some(
      (entry) => typeof entry === "string" && entry.toLowerCase() === modality.toLowerCase(),
    );
  }

  #applyAlias(name: string): string {
    const aliases = this.#config.modelAliases;
    if (!aliases) return name;
    if (Object.hasOwn(aliases, name)) {
      const direct = aliases[name];
      if (direct) return direct;
    }
    const [provider, rest] = [name.split("/")[0], name.includes("/") ? name.slice(name.indexOf("/") + 1) : name];
    if (provider && rest && Object.hasOwn(aliases, rest)) {
      const nested = aliases[rest];
      if (nested) return nested;
    }
    return name;
  }

  /**
   * The catalogue as this deployment serves it.
   *
   * Filtering at the boundary (never into `#catalog`) keeps the upstream answer —
   * including the empty-answer retention clock — independent of the allow-list.
   */
  #visible(catalog: ModelCatalog): ModelCatalog {
    if (this.#config.allowedModels.length === 0) return catalog;
    const models = catalog.models.filter((model) => this.#isModelAllowed(model));
    return models.length === catalog.models.length ? catalog : { ...catalog, models };
  }

  /**
   * True when `OPENCODE_ALLOWED_MODELS` permits this model.
   *
   * An empty/unset list allows everything. An entry matches the canonical
   * `provider/model` id, the bare model id, or an alias name in
   * `OPENCODE_MODEL_ALIASES` that resolves to this model. Matching the alias name
   * as well as its target keeps `GET /v1/models` and `resolve()` in agreement: a
   * model the list names only through an alias stays listed and callable under
   * either identifier. A variant suffix is never part of an entry: every variant
   * of an allowed model is allowed.
   */
  #isModelAllowed(info: OpencodeModelInfo): boolean {
    const allowed = this.#config.allowedModels;
    if (allowed.length === 0) return true;
    const identifiers = new Set<string>([`${info.providerID}/${info.modelID}`, info.modelID, info.id]);
    for (const [alias, target] of Object.entries(this.#config.modelAliases ?? {})) {
      if (this.#aliasTargets(target, info)) identifiers.add(alias);
    }
    return allowed.some((entry) => identifiers.has(entry));
  }

  /** True when an alias target names `info` (`provider/model`, `model` or `#variant`). */
  #aliasTargets(target: string, info: OpencodeModelInfo): boolean {
    const withoutVariant = target.includes("#") ? target.slice(0, target.lastIndexOf("#")) : target;
    const bare = withoutVariant.includes("/")
      ? withoutVariant.slice(withoutVariant.indexOf("/") + 1)
      : withoutVariant;
    return (
      withoutVariant === `${info.providerID}/${info.modelID}` || bare === info.modelID || bare === info.id
    );
  }
}

export { DEFAULT_VARIANT };
