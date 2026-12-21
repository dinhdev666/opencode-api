/**
 * Mapping between OpenAI `reasoning_effort` / Anthropic `thinking.budget_tokens`
 * and the thinking-effort variants OpenCode exposes per model.
 */
import { ApiError } from "../../errors.js";
import type { ReasoningRequest } from "../../types/internal.js";

/** Ordered thinking-effort ladder, weakest first. */
export const EFFORT_ORDER = ["none", "minimal", "low", "medium", "high", "xhigh", "max"] as const;
export type Effort = (typeof EFFORT_ORDER)[number];

/** Upstream variant id that means "no explicit thinking effort". */
export const DEFAULT_VARIANT = "default";

export interface VariantDecision {
  /** Variant to send upstream, if any. */
  variant?: string;
  /** True when the request asked for thinking and the model supports it. */
  reasoningEnabled: boolean;
  /** Effort actually selected, if any. */
  effort?: Effort;
  /** Variant ids the model accepts (`default` included). */
  available: string[];
  /** Human-readable explanation, surfaced through response metadata and logs. */
  note?: string;
}

export interface ResolveVariantInput {
  available: string[];
  reasoning?: ReasoningRequest;
  /** Variant requested explicitly through `model#variant`. */
  explicitVariant?: string;
  /** Server-wide policy for reasoning output. */
  mode: "off" | "on-request" | "always";
}

/**
 * Every spelling clients use for a thinking effort, mapped to the ladder.
 *
 * Hoisted to module scope: `normaliseEffort()` runs for every variant of every
 * catalogue entry on `GET /v1/models` and several times per completion, and the
 * object literal used to be allocated on every one of those calls. Frozen so a
 * stray write cannot corrupt the mapping for the whole process.
 */
const EFFORT_ALIASES: Readonly<Record<string, Effort>> = Object.freeze({
  none: "none",
  off: "none",
  disabled: "none",
  false: "none",
  minimal: "minimal",
  min: "minimal",
  lowest: "minimal",
  low: "low",
  medium: "medium",
  mid: "medium",
  default: "medium",
  normal: "medium",
  high: "high",
  xhigh: "xhigh",
  extrahigh: "xhigh",
  veryhigh: "xhigh",
  max: "max",
  maximum: "max",
  highest: "max",
});

/** Normalise the many spellings clients use for thinking effort. */
export function normaliseEffort(value: string | undefined): Effort | undefined {
  if (!value) return undefined;
  const token = value.trim().toLowerCase().replace(/[\s_-]/g, "");
  if (token === "") return undefined;
  return Object.hasOwn(EFFORT_ALIASES, token) ? EFFORT_ALIASES[token] : undefined;
}

/** Bucket an Anthropic thinking budget into an effort label. */
export function effortFromBudget(budgetTokens: number): Effort {
  if (!Number.isFinite(budgetTokens) || budgetTokens <= 0) return "minimal";
  if (budgetTokens < 2_000) return "minimal";
  if (budgetTokens < 6_000) return "low";
  if (budgetTokens < 16_000) return "medium";
  if (budgetTokens < 40_000) return "high";
  if (budgetTokens < 80_000) return "xhigh";
  return "max";
}

/** Bucket an effort back into a representative token budget. */
export function budgetFromEffort(effort: Effort): number {
  switch (effort) {
    case "none":
      return 0;
    case "minimal":
      return 1_024;
    case "low":
      return 4_000;
    case "medium":
      return 12_000;
    case "high":
      return 32_000;
    case "xhigh":
      return 64_000;
    case "max":
      return 128_000;
    default:
      return 12_000;
  }
}

/**
 * The variants that can actually satisfy a reasoning request.
 *
 * `default` is not an effort, and an explicit `none` variant means "thinking
 * disabled" — selecting it while reporting `reasoningEnabled: true` would be a
 * contradiction, so `none` is excluded from the ladder entirely.
 */
function reasoningVariants(available: string[]): Array<{ variant: string; effort: Effort }> {
  const ladder: Array<{ variant: string; effort: Effort }> = [];
  for (const variant of available) {
    if (variant === DEFAULT_VARIANT) continue;
    const effort = normaliseEffort(variant);
    if (effort === undefined || effort === "none") continue;
    ladder.push({ variant, effort });
  }
  return ladder;
}

/**
 * Pick the item nearest `target` on the effort ladder.
 *
 * Distances are compared by ladder position, the first item wins an exact tie
 * for the minimum, and a tie at or above the requested effort is preferred.
 * Both runtime variant selection and the catalogue's `default_effort` use this
 * one rule, so the advertised default cannot drift from the selected variant.
 */
export function nearestByEffort<T>(
  items: readonly T[],
  effortOf: (item: T) => Effort,
  target: Effort,
): T | undefined {
  const targetIndex = EFFORT_ORDER.indexOf(target);
  let best: T | undefined;
  let bestDistance = Number.POSITIVE_INFINITY;
  for (const item of items) {
    const distance = Math.abs(EFFORT_ORDER.indexOf(effortOf(item)) - targetIndex);
    if (distance < bestDistance) {
      best = item;
      bestDistance = distance;
    }
  }
  if (best === undefined) return undefined;
  for (const item of items) {
    const index = EFFORT_ORDER.indexOf(effortOf(item));
    if (Math.abs(index - targetIndex) === bestDistance && index >= targetIndex) return item;
  }
  return best;
}

/** Pick the closest variant a model actually offers. */
function nearestVariant(available: string[], effort: Effort): string | undefined {
  const ladder = reasoningVariants(available);
  return nearestByEffort(ladder, (entry) => entry.effort, effort)?.variant;
}

/** True when the model exposes at least one real thinking-effort variant. */
export function supportsReasoning(available: string[]): boolean {
  return reasoningVariants(available).length > 0;
}

/**
 * Decide which upstream variant to use and whether reasoning output should be
 * surfaced to the caller.
 */
export function resolveVariant(input: ResolveVariantInput): VariantDecision {
  const available = [...new Set([DEFAULT_VARIANT, ...input.available])];
  const reasoning = input.reasoning;
  const wantsReasoning = reasoning !== undefined && reasoning.enabled && reasoning.disabled !== true;

  // The kill switch outranks every other spelling, including an explicit
  // `model#variant`. Checking it after the explicit branch let `model#high`
  // select the `high` variant upstream and report `reasoningEnabled: true`
  // under `OPENCODE_REASONING_DEFAULT=off`, contradicting the documented
  // "never select a variant, never surface reasoning" policy.
  if (input.mode === "off") {
    return { reasoningEnabled: false, available, note: "reasoning is disabled by server configuration" };
  }

  if (
    input.explicitVariant !== undefined &&
    input.explicitVariant !== "" &&
    input.explicitVariant !== DEFAULT_VARIANT
  ) {
    if (available.includes(input.explicitVariant)) {
      const effort = normaliseEffort(input.explicitVariant);
      return {
        variant: input.explicitVariant,
        // `reasoningVariants()` excludes `none` because a variant that disables
        // thinking must never be reported as surfacing it; the explicit branch
        // needed the same guard. `none` *is* sent upstream, so the model cannot
        // think while every surface published `x_opencode.reasoning.enabled: true`
        // and the Responses stream waited for an item that never arrived.
        reasoningEnabled:
          effort !== undefined && effort !== "none" && (wantsReasoning || input.mode === "always"),
        effort,
        available,
        note: `variant '${input.explicitVariant}' requested through the model name`,
      };
    }
    return {
      // No thinking-capable variant was selected, so the orchestrator cannot
      // surface reasoning as enabled just because the caller asked for it or
      // named a variant this model does not offer (including `#none`).
      reasoningEnabled: false,
      available,
      note: `variant '${input.explicitVariant}' is not available for this model; using the provider default`,
    };
  }

  if (!wantsReasoning && input.mode !== "always") {
    return { reasoningEnabled: false, available, note: "no thinking effort requested" };
  }

  if (!supportsReasoning(available)) {
    return {
      reasoningEnabled: false,
      available,
      note: "the selected model does not expose thinking-effort variants",
    };
  }

  let effort: Effort;
  if (reasoning?.budgetTokens !== undefined && reasoning.effort === undefined) {
    effort = effortFromBudget(reasoning.budgetTokens);
  } else if (reasoning?.effort !== undefined) {
    effort = normaliseEffort(reasoning.effort) ?? "medium";
  } else {
    effort = "medium";
  }

  if (effort === "none") {
    return {
      reasoningEnabled: false,
      available,
      note: "thinking effort resolved to 'none'",
    };
  }

  const variant = nearestVariant(available, effort);
  if (!variant) {
    return { reasoningEnabled: false, available, note: "no matching thinking-effort variant" };
  }

  return {
    variant,
    reasoningEnabled: true,
    effort,
    available,
    note: variant === effort ? undefined : `thinking effort '${effort}' mapped to variant '${variant}'`,
  };
}

/**
 * Build a normalised reasoning request from an OpenAI `reasoning_effort` value.
 *
 * A non-empty value `normaliseEffort()` does not know is rejected with
 * `400 invalid_request` naming `reasoning_effort`: the previous behaviour
 * returned `{ enabled: true, effort: "banana" }`, which `resolveVariant()`
 * silently bucketed to `medium`, so a typo quietly turned thinking on. Every
 * other adapter field is validated the same way (see `assertHonouredParameters`).
 * An empty value still means "unset", exactly as before.
 */
export function reasoningFromEffort(
  effort: string | undefined | null,
  param: string = "reasoning_effort",
): ReasoningRequest | undefined {
  if (effort === undefined || effort === null || effort.trim() === "") return undefined;
  const normalised = normaliseEffort(effort);
  if (normalised === undefined) {
    throw ApiError.badRequest(
      `\`${param}\` must be one of ${EFFORT_ORDER.join(", ")} (received \`${effort}\`).`,
      { code: "invalid_request", param },
    );
  }
  if (normalised === "none") return { enabled: false, effort: "none", disabled: true };
  return { enabled: true, effort: normalised };
}

/**
 * Build a normalised reasoning request from an Anthropic `thinking` object.
 *
 * `type: "adaptive"` is the current Anthropic spelling for "let the model
 * decide how much to think"; OpenCode only exposes discrete effort variants, so
 * it maps to the documented medium bucket. An explicit `effort` or
 * `budget_tokens` on the object still takes precedence, and the Anthropic
 * adapter may refine the medium bucket with `output_config.effort`.
 */
export function reasoningFromThinking(
  thinking: { type?: string; budget_tokens?: number; effort?: string } | undefined | null,
): ReasoningRequest | undefined {
  if (!thinking) return undefined;
  const type = thinking.type?.toLowerCase();
  if (type === "disabled") return { enabled: false, disabled: true };
  if (typeof thinking.budget_tokens === "number") {
    return { enabled: true, budgetTokens: thinking.budget_tokens };
  }
  // `thinking.effort` is the documented alias of `reasoning_effort`, so it goes
  // through the same validation: an unknown value used to be accepted verbatim
  // and silently bucketed to `medium` by `resolveVariant()`.
  if (typeof thinking.effort === "string" && thinking.effort.trim() !== "") {
    return reasoningFromEffort(thinking.effort, "thinking.effort");
  }
  if (type === "enabled" || type === "adaptive") return { enabled: true, effort: "medium" };
  return undefined;
}
