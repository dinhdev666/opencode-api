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
      // A freshly started OpenCode server can answer `/api/agent` with an empty
      // list before its built-in agents are registered; retry once instead of
      // caching that empty result for the whole TTL.
      const resolvedAgents =
        agents.length === 0 ? await this.#retryAgents() : agents;
      const catalog: ModelCatalog = { models, providers, agents: resolvedAgents, fetchedAt: Date.now() };
      this.#catalog = catalog;
      this.#log.debug(
        { models: models.length, agents: resolvedAgents.length },
        "refreshed model catalog",
      );
      return catalog;
    })().finally(() => {
      this.#inFlight = undefined;
    });

    return this.#inFlight;
  }

  async #retryAgents(): Promise<OpencodeAgentInfo[]> {
    for (const delayMs of [500, 1_500]) {
      await new Promise((resolve) => setTimeout(resolve, delayMs));
      try {
        const agents = await this.#client.listAgents();
        if (agents.length > 0) return agents;
      } catch {
        /* keep retrying */
      }
    }
    return [];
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
