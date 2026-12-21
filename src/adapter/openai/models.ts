/**
 * OpenAI-compatible model listing surface.
 *
 * `GET /v1/models` and `GET /v1/models/:id` render the OpenCode catalogue in the
 * shape OpenAI clients expect, plus a few non-standard extension fields
 * (`name`, `context_length`, `max_output_tokens`, `capabilities`, `reasoning`,
 * `status`, `enabled`) that make the catalogue directly usable by clients.
 */
import type { FastifyInstance, FastifyReply } from "fastify";
import {
  DEFAULT_VARIANT,
  EFFORT_ORDER,
  nearestByEffort,
  normaliseEffort,
  type Effort,
} from "../common/reasoning.js";
import type { AppContext } from "../../context.js";
import { ApiError } from "../../errors.js";
import type { OpencodeModelInfo } from "../../types/opencode.js";
import { unixSeconds } from "./shared.js";

/** Reasoning metadata derived from a model's thinking-effort variants. */
export interface OpenAiModelReasoning {
  supported: boolean;
  efforts: Effort[];
  default_effort: Effort | null;
}

/** One entry of the OpenAI `/v1/models` payload. */
export interface OpenAiModelEntry {
  id: string;
  object: "model";
  created: number;
  owned_by: string;
  /** Extension: human-readable model name. */
  name: string;
  /** Extension: maximum context window in tokens. */
  context_length: number;
  /** Extension: maximum number of output tokens. */
  max_output_tokens: number;
  /** Extension: input/output modality and feature support. */
  capabilities: {
    tools: boolean;
    input: string[];
    output: string[];
    temperature: boolean;
  };
  /** Extension: thinking-effort support derived from the model variants. */
  reasoning: OpenAiModelReasoning;
  /** Extension: upstream lifecycle status (`active`, `beta`, ...). */
  status: string;
  /** Extension: whether the model is usable. */
  enabled: boolean;
}

interface OpenAiModelList {
  object: "list";
  data: OpenAiModelEntry[];
}

export function registerOpenAiModelRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.get("/v1/models", async (request, reply) => {
    const query = request.query as Record<string, unknown> | undefined;
    const force = isRefreshFlag(query?.["refresh"]);
    const catalog = await ctx.models.catalog(force);
    const now = unixSeconds();

    const data = catalog.models.map((info) => modelEntry(info, now));
    data.sort(compareById);
    const payload: OpenAiModelList = { object: "list", data };
    return reply.send(payload);
  });

  app.get<{ Params: { id: string } }>("/v1/models/:id", async (request, reply) => {
    return sendModel(ctx, request.params.id, reply);
  });

  // Model ids contain a `/` (`provider/model`); the wildcard keeps the canonical
  // form addressable without percent-encoding while `:id` serves bare ids.
  app.get<{ Params: { "*": string } }>("/v1/models/*", async (request, reply) => {
    return sendModel(ctx, request.params["*"], reply);
  });
}

async function sendModel(ctx: AppContext, rawId: string, reply: FastifyReply): Promise<FastifyReply> {
  const entry = await lookupModel(ctx, rawId);
  return reply.send(entry);
}

/** Resolve a model reference and map `model_not_found` to a 404 with `param: "model"`. */
async function lookupModel(ctx: AppContext, rawId: string): Promise<OpenAiModelEntry> {
  const id = rawId.trim();
  if (id === "") throw modelNotFound(rawId);

  let info: OpencodeModelInfo | undefined;
  try {
    const resolved = await ctx.models.resolve(id);
    info = resolved.info;
  } catch (error) {
    if (error instanceof ApiError && error.status === 404) throw modelNotFound(id);
    // `GET /v1/models` lists a disabled catalogue entry (`enabled: false`) and
    // documents this endpoint as "one entry in exactly the same shape as a member
    // of the list". `resolve()` refuses to *run* a disabled model, so the lookup
    // used to answer `400 model_disabled` for a model the list had just offered.
    // Render the entry; the completion surfaces keep refusing it.
    if (error instanceof ApiError && error.code === "model_disabled") {
      const listed = await ctx.models.find(id);
      if (listed === undefined) throw modelNotFound(id);
      return modelEntry(listed, unixSeconds());
    }
    throw error;
  }
  if (!info) throw modelNotFound(id);
  return modelEntry(info, unixSeconds());
}

function modelNotFound(id: string): ApiError {
  const label = id.trim() === "" ? "unknown" : id;
  return ApiError.notFound(`Model '${label}' was not found. Call GET /v1/models for the list of available models.`, {
    code: "model_not_found",
    param: "model",
  });
}

/** Render one catalogue record in the OpenAI model shape. */
function modelEntry(info: OpencodeModelInfo, now: number): OpenAiModelEntry {
  const variants = (Array.isArray(info.variants) ? info.variants : [])
    .map((variant) => (variant !== null && typeof variant === "object" ? variant.id : undefined))
    .filter((id): id is string => typeof id === "string" && id.length > 0);
  // `supported: false` promises an empty ladder; a model whose only variant is
  // `none` cannot reason, so listing that variant as an effort (and naming it the
  // default) contradicted the documented shape.
  //
  // One normalisation per variant, not one per (effort, variant) pair:
  // `normaliseEffort()` trims, lowercases and strips separators with a regex, so
  // the previous `EFFORT_ORDER.filter((effort) => variants.some(…))` re-normalised
  // every variant up to seven times per rendered model. `default` is not an effort
  // and `none` means "thinking disabled", so both are skipped — exactly what
  // `supportsReasoning()` does internally.
  //
  // `default` must be skipped *before* normalisation: `normaliseEffort("default")`
  // maps to `medium`, so a model whose only variant is `default` used to be
  // advertised as reasoning-capable with `efforts: ["medium"]` while
  // `resolveVariant()` refused reasoning for it.
  const normalised = new Set<Effort>();
  for (const variant of variants) {
    if (variant === DEFAULT_VARIANT) continue;
    const effort = normaliseEffort(variant);
    if (effort !== undefined && effort !== "none") normalised.add(effort);
  }
  const supported = normalised.size > 0;
  const efforts = supported ? EFFORT_ORDER.filter((effort) => normalised.has(effort)) : [];

  return {
    id: `${info.providerID}/${info.modelID}`,
    object: "model",
    created: releasedSeconds(info.time?.released, now),
    owned_by: info.providerID,
    name: info.name,
    context_length: numberOr(info.limit?.context, 0),
    max_output_tokens: numberOr(info.limit?.output, 0),
    capabilities: {
      tools: info.capabilities.tools === true,
      input: Array.isArray(info.capabilities.input)
        ? info.capabilities.input.filter((entry): entry is string => typeof entry === "string")
        : [],
      output: Array.isArray(info.capabilities.output)
        ? info.capabilities.output.filter((entry): entry is string => typeof entry === "string")
        : [],
      temperature: info.capabilities.temperature ?? true,
    },
    reasoning: {
      supported,
      efforts,
      default_effort: supported ? defaultEffort(efforts) : null,
    },
    status: info.status,
    enabled: info.enabled,
  };
}

/**
 * Effort the gateway picks when the caller asks for reasoning without naming an
 * effort: the variant nearest to `medium`, mirroring `resolveVariant`.
 */
function defaultEffort(efforts: Effort[]): Effort | null {
  return nearestByEffort(efforts, (effort) => effort, "medium") ?? null;
}

/**
 * `time.released` is a Unix timestamp in **milliseconds** (verified against
 * opencode 2.3.2: e.g. `1792195200000`), while OpenAI's `created` field is in
 * seconds. Values that look like seconds are passed through unchanged so the
 * adapter keeps working if upstream ever switches units. `0`/missing falls back
 * to now.
 */
function releasedSeconds(released: number | undefined, now: number): number {
  if (typeof released !== "number" || !Number.isFinite(released) || released <= 0) return now;
  return released > 1e11 ? Math.floor(released / 1000) : Math.floor(released);
}

function numberOr(value: number | undefined, fallback: number): number {
  return typeof value === "number" && Number.isFinite(value) ? value : fallback;
}

/** Stable, locale-independent ordering by canonical model id. */
function compareById(left: OpenAiModelEntry, right: OpenAiModelEntry): number {
  if (left.id < right.id) return -1;
  if (left.id > right.id) return 1;
  return 0;
}

function isRefreshFlag(value: unknown): boolean {
  if (value === undefined || value === null) return false;
  if (typeof value === "boolean") return value;
  if (typeof value === "number") return value !== 0;
  if (typeof value === "string") {
    const token = value.trim().toLowerCase();
    return token === "1" || token === "true" || token === "yes";
  }
  return false;
}
