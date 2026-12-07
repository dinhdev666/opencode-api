/**
 * Model registry: resolves caller-supplied model names against the models the
 * OpenCode server actually exposes, and caches their capabilities.
 */
import type { Config } from "../config.js";
import { ApiError } from "../errors.js";
import type { Logger } from "../logger.js";
import type { OpencodeAgentInfo, OpencodeModelInfo, OpencodeProviderInfo } from "../types/opencode.js";
import type { OpencodeClient } from "./client.js";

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

const DEFAULT_VARIANT = "default";

export class ModelRegistry {
  readonly #client: OpencodeClient;
  readonly #config: Config;
  readonly #log: Logger;

  #catalog?: ModelCatalog;
  #inFlight?: Promise<ModelCatalog>;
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

  constructor(client: OpencodeClient, config: Config, log: Logger) {
    this.#client = client;
    this.#config = config;
    this.#log = log;
  }

  get cached(): ModelCatalog | undefined {
    return this.#catalog;
  }

  async catalog(force = false): Promise<ModelCatalog> {
    if (!force && this.#catalog && Date.now() - this.#catalog.fetchedAt < this.#config.modelCacheTtlMs) {
      return this.#catalog;
    }
    if (this.#inFlight) return this.#inFlight;

    this.#inFlight = (async () => {
      const [models, providers, agents] = await Promise.all([
        this.#client.listModels(),
        this.#client.listProviders().catch(() => [] as OpencodeProviderInfo[]),
        this.#client.listAgents().catch(() => [] as OpencodeAgentInfo[]),
      ]);
      // A freshly started OpenCode server reports readiness before its providers
      // and built-in agents are registered, so the first `/api/model` or
      // `/api/agent` call can answer an empty list. Retry briefly instead of
      // caching that answer for the whole TTL.
      const settled = await this.#retryEmpty(models, agents);
      const catalog: ModelCatalog = {
        models: settled.models,
        providers,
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
    })().finally(() => {
      this.#inFlight = undefined;
    });

    return this.#inFlight;
  }

  /**
   * Re-read the parts of the catalogue that can arrive empty right after the
   * server starts.
   *
   * Both lists are retried independently, with short delays, so a cold start
   * costs at most about a second before the caller sees the real answer.
   */
  async #retryEmpty(
    models: OpencodeModelInfo[],
    agents: OpencodeAgentInfo[],
  ): Promise<{ models: OpencodeModelInfo[]; agents: OpencodeAgentInfo[] }> {
    let currentModels = models;
    let currentAgents = agents;

    for (const delayMs of [250, 750]) {
      if (currentModels.length > 0 && currentAgents.length > 0) break;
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
    }

    return { models: currentModels, agents: currentAgents };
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

  /** Find an exact model record by canonical id, bare id, or alias. */
  async find(name: string): Promise<OpencodeModelInfo | undefined> {
    const { models } = await this.catalog();
    const target = this.#applyAlias(name);
    const bare = target.includes("/") ? target.slice(target.indexOf("/") + 1) : target;
    return (
      models.find((model) => `${model.providerID}/${model.modelID}` === target) ??
      models.find((model) => model.id === target) ??
      models.find((model) => model.modelID === bare) ??
      models.find((model) => model.modelID === bare.split("#")[0]) ??
      models.find((model) => model.name.toLowerCase() === bare.toLowerCase())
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

    const info = await this.find(base);
    if (!info) {
      throw ApiError.notFound(
        `Model '${name}' was not found. Call GET /v1/models for the list of available models.`,
        { code: "model_not_found", param: "model" },
      );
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
    for (const variant of info?.variants ?? []) {
      if (variant.id) ids.add(variant.id);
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
    return info.capabilities.input.map((entry) => entry.toLowerCase()).includes(modality.toLowerCase());
  }

  #applyAlias(name: string): string {
    const aliases = this.#config.modelAliases;
    if (!aliases) return name;
    const direct = aliases[name];
    if (direct) return direct;
    const [provider, rest] = [name.split("/")[0], name.includes("/") ? name.slice(name.indexOf("/") + 1) : name];
    if (provider && rest && aliases[rest]) return aliases[rest] as string;
    return name;
  }
}

export { DEFAULT_VARIANT };
