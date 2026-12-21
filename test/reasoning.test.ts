import { describe, expect, it } from "vitest";
import { ApiError } from "../src/errors.js";
import {
  EFFORT_ORDER,
  budgetFromEffort,
  effortFromBudget,
  normaliseEffort,
  reasoningFromEffort,
  reasoningFromThinking,
  resolveVariant,
  supportsReasoning,
} from "../src/adapter/common/reasoning.js";

const FULL_LADDER = ["default", "minimal", "low", "medium", "high", "xhigh", "max"];
const SHORT_LADDER = ["default", "low", "high", "max"];
const NO_LADDER = ["default"];

describe("reasoning effort helpers", () => {
  it("exposes an ordered ladder", () => {
    expect(EFFORT_ORDER[0]).toBe("none");
    expect(EFFORT_ORDER.at(-1)).toBe("max");
  });

  it("normalises the spellings clients use", () => {
    expect(normaliseEffort("HIGH")).toBe("high");
    expect(normaliseEffort("x-high")).toBe("xhigh");
    expect(normaliseEffort("extra high")).toBe("xhigh");
    expect(normaliseEffort("off")).toBe("none");
    expect(normaliseEffort("disabled")).toBe("none");
    expect(normaliseEffort("mid")).toBe("medium");
    expect(normaliseEffort("nonsense")).toBeUndefined();
    expect(normaliseEffort(undefined)).toBeUndefined();
  });

  it("normalises every accepted spelling", () => {
    // The 21-entry alias object used to be allocated inside `normaliseEffort()`,
    // which runs for every model variant on GET /v1/models and several times per
    // completion. The table is now module-level; this pins every spelling it
    // answers, while the allocation budget is measured by `pnpm bench:perf`
    // rather than by a wall-clock assertion in the unit gate.
    const table: Array<[string, string]> = [
      ["none", "none"],
      ["off", "none"],
      ["disabled", "none"],
      ["false", "none"],
      ["minimal", "minimal"],
      ["min", "minimal"],
      ["lowest", "minimal"],
      ["low", "low"],
      ["medium", "medium"],
      ["mid", "medium"],
      ["default", "medium"],
      ["normal", "medium"],
      ["high", "high"],
      ["xhigh", "xhigh"],
      ["extrahigh", "xhigh"],
      ["veryhigh", "xhigh"],
      ["max", "max"],
      ["maximum", "max"],
      ["highest", "max"],
    ];
    for (const [spelling, effort] of table) {
      expect(normaliseEffort(spelling)).toBe(effort);
      // Case, inner whitespace, `_` and `-` are all stripped before the lookup.
      expect(normaliseEffort(spelling.toUpperCase())).toBe(effort);
    }
    expect(normaliseEffort(" extra-high ")).toBe("xhigh");
    expect(normaliseEffort("very_high")).toBe("xhigh");

  });

  it("buckets budgets and back again", () => {
    expect(effortFromBudget(0)).toBe("minimal");
    expect(effortFromBudget(1_500)).toBe("minimal");
    expect(effortFromBudget(5_000)).toBe("low");
    expect(effortFromBudget(12_000)).toBe("medium");
    expect(effortFromBudget(30_000)).toBe("high");
    expect(effortFromBudget(70_000)).toBe("xhigh");
    expect(effortFromBudget(200_000)).toBe("max");
    for (const effort of EFFORT_ORDER) {
      expect(effortFromBudget(budgetFromEffort(effort))).toBe(effort === "none" ? "minimal" : effort);
    }
  });

  it("detects whether a model exposes effort variants", () => {
    expect(supportsReasoning(FULL_LADDER)).toBe(true);
    expect(supportsReasoning(SHORT_LADDER)).toBe(true);
    expect(supportsReasoning(NO_LADDER)).toBe(false);
  });

  it("keeps the provider default when no effort was requested", () => {
    const decision = resolveVariant({ available: FULL_LADDER, mode: "on-request" });
    expect(decision.variant).toBeUndefined();
    expect(decision.reasoningEnabled).toBe(false);
  });

  it("maps a requested effort onto the exact variant", () => {
    const decision = resolveVariant({
      available: FULL_LADDER,
      reasoning: { enabled: true, effort: "high" },
      mode: "on-request",
    });
    expect(decision.variant).toBe("high");
    expect(decision.reasoningEnabled).toBe(true);
    expect(decision.effort).toBe("high");
  });

  it("snaps to the nearest available variant, rounding up on a tie", () => {
    const decision = resolveVariant({
      available: SHORT_LADDER,
      reasoning: { enabled: true, effort: "medium" },
      mode: "on-request",
    });
    expect(decision.variant).toBe("high");
    expect(decision.note).toContain("mapped");
  });

  it("prefers a variant at or above the request when tied", () => {
    const decision = resolveVariant({
      available: ["default", "minimal", "high"],
      reasoning: { enabled: true, effort: "medium" },
      mode: "on-request",
    });
    expect(decision.variant).toBe("high");
  });

  it("honours an explicit budget instead of an effort label", () => {
    const decision = resolveVariant({
      available: FULL_LADDER,
      reasoning: { enabled: true, budgetTokens: 30_000 },
      mode: "on-request",
    });
    expect(decision.variant).toBe("high");
  });

  it("turns effort=none into no reasoning", () => {
    const decision = resolveVariant({
      available: FULL_LADDER,
      reasoning: { enabled: false, effort: "none", disabled: true },
      mode: "on-request",
    });
    expect(decision.variant).toBeUndefined();
    expect(decision.reasoningEnabled).toBe(false);
  });

  it("reports that a model cannot think when it has no variants", () => {
    const decision = resolveVariant({
      available: NO_LADDER,
      reasoning: { enabled: true, effort: "high" },
      mode: "on-request",
    });
    expect(decision.variant).toBeUndefined();
    expect(decision.reasoningEnabled).toBe(false);
    expect(decision.note).toContain("does not expose");
  });

  it("never selects a 'none' variant when reasoning was requested", () => {
    // A model whose only effort variant is `none` cannot think at all.
    expect(supportsReasoning(["default", "none"])).toBe(false);
    const unsupported = resolveVariant({
      available: ["default", "none"],
      reasoning: { enabled: true, effort: "minimal" },
      mode: "on-request",
    });
    expect(unsupported.variant).toBeUndefined();
    expect(unsupported.reasoningEnabled).toBe(false);

    // With a real effort variant available, `none` must be skipped, not chosen
    // just because it is the closest entry on the ladder.
    const decision = resolveVariant({
      available: ["default", "none", "high"],
      reasoning: { enabled: true, effort: "minimal" },
      mode: "on-request",
    });
    expect(decision.variant).toBe("high");
    expect(decision.reasoningEnabled).toBe(true);
  });

  it("forces medium when the server policy is 'always'", () => {
    const decision = resolveVariant({ available: FULL_LADDER, mode: "always" });
    expect(decision.variant).toBe("medium");
    expect(decision.reasoningEnabled).toBe(true);
  });

  it("disables reasoning when the server policy is 'off'", () => {
    const decision = resolveVariant({
      available: FULL_LADDER,
      reasoning: { enabled: true, effort: "high" },
      mode: "off",
    });
    expect(decision.variant).toBeUndefined();
    expect(decision.reasoningEnabled).toBe(false);
  });

  it("keeps the 'off' policy authoritative over an explicit model#variant (B-05)", () => {
    for (const explicitVariant of ["minimal", "low", "medium", "high", "xhigh", "max", "none", "unknown"]) {
      const decision = resolveVariant({
        available: FULL_LADDER,
        explicitVariant,
        reasoning: { enabled: true, effort: "high" },
        mode: "off",
      });
      expect(decision.variant, explicitVariant).toBeUndefined();
      expect(decision.reasoningEnabled, explicitVariant).toBe(false);
      expect(decision.effort, explicitVariant).toBeUndefined();
      expect(decision.note).toContain("disabled by server configuration");
    }
  });

  it("keeps explicit variants working under on-request and always (B-05)", () => {
    const quiet = resolveVariant({ available: FULL_LADDER, explicitVariant: "high", mode: "on-request" });
    expect(quiet.variant).toBe("high");
    expect(quiet.reasoningEnabled).toBe(false);
    expect(quiet.effort).toBe("high");

    const requested = resolveVariant({
      available: FULL_LADDER,
      explicitVariant: "high",
      reasoning: { enabled: true, effort: "high" },
      mode: "on-request",
    });
    expect(requested.variant).toBe("high");
    expect(requested.reasoningEnabled).toBe(true);
    expect(requested.effort).toBe("high");

    const forced = resolveVariant({ available: FULL_LADDER, explicitVariant: "xhigh", mode: "always" });
    expect(forced.variant).toBe("xhigh");
    expect(forced.reasoningEnabled).toBe(true);
    expect(forced.effort).toBe("xhigh");
  });

  it("passes through an explicit variant from the model name", () => {
    const decision = resolveVariant({
      available: FULL_LADDER,
      explicitVariant: "xhigh",
      reasoning: { enabled: true, effort: "xhigh" },
      mode: "on-request",
    });
    expect(decision.variant).toBe("xhigh");
    expect(decision.reasoningEnabled).toBe(true);
  });

  it("ignores an explicit variant the model does not offer", () => {
    const decision = resolveVariant({ available: SHORT_LADDER, explicitVariant: "xhigh", mode: "on-request" });
    expect(decision.variant).toBeUndefined();
    expect(decision.note).toContain("not available");
  });

  it("builds reasoning requests from OpenAI and Anthropic inputs", () => {
    expect(reasoningFromEffort("high")).toEqual({ enabled: true, effort: "high" });
    // Every spelling in the alias table normalises to the same internal value.
    expect(reasoningFromEffort("EXTRA-HIGH")).toEqual({ enabled: true, effort: "xhigh" });
    expect(reasoningFromEffort("none")).toMatchObject({ enabled: false, disabled: true });
    expect(reasoningFromEffort(undefined)).toBeUndefined();
    expect(reasoningFromEffort("")).toBeUndefined();
    expect(reasoningFromThinking({ type: "enabled", budget_tokens: 4_000 })).toEqual({
      enabled: true,
      budgetTokens: 4_000,
    });
    expect(reasoningFromThinking({ type: "disabled" })).toMatchObject({ enabled: false, disabled: true });
    expect(reasoningFromThinking({ type: "enabled" })).toMatchObject({ enabled: true, effort: "medium" });
    expect(reasoningFromThinking(undefined)).toBeUndefined();
  });

  it("maps Anthropic adaptive thinking to enabled medium effort", () => {
    // Current Anthropic clients send `{"type":"adaptive"}` instead of an
    // explicit budget. The gateway cannot ask the provider to decide, so it
    // selects the documented medium bucket; an explicit effort still wins.
    expect(reasoningFromThinking({ type: "adaptive" })).toEqual({ enabled: true, effort: "medium" });
    expect(reasoningFromThinking({ type: "adaptive", effort: "HIGH" })).toEqual({
      enabled: true,
      effort: "high",
    });
  });

  it("rejects a non-empty effort the alias table does not know", () => {
    // P8: the value used to be passed through, and `resolveVariant()` bucketed
    // it to `medium`, so `reasoning_effort: "banana"` silently enabled
    // thinking. It is now a 400 naming the field, exactly like the other
    // validated adapter fields.
    expect(() => reasoningFromEffort("banana")).toThrowError(ApiError);
    try {
      reasoningFromEffort("  Banana  ");
      expect.unreachable("an unmapped effort must be rejected");
    } catch (error) {
      expect(error).toBeInstanceOf(ApiError);
      const apiError = error as ApiError;
      expect(apiError.status).toBe(400);
      expect(apiError.code).toBe("invalid_request");
      expect(apiError.param).toBe("reasoning_effort");
    }
    // Whitespace-only is still "unset", not an invalid value.
    expect(reasoningFromEffort("   ")).toBeUndefined();
  });

  it("validates thinking.effort through the same alias table", () => {
    // The documented alias used to bypass validation: `{type:"enabled",
    // effort:"banana"}` was accepted verbatim and `resolveVariant()` bucketed it
    // to `medium`, so a typo silently turned thinking on.
    expect(reasoningFromThinking({ type: "enabled", effort: "HIGH" })).toEqual({ enabled: true, effort: "high" });
    expect(reasoningFromThinking({ type: "enabled", effort: "none" })).toMatchObject({
      enabled: false,
      disabled: true,
    });
    try {
      reasoningFromThinking({ type: "enabled", effort: "banana" });
      expect.unreachable("an unmapped thinking effort must be rejected");
    } catch (error) {
      expect(error).toBeInstanceOf(ApiError);
      expect((error as ApiError).status).toBe(400);
      expect((error as ApiError).param).toBe("thinking.effort");
    }
    // Whitespace-only is "unset", so `type: "enabled"` still means medium.
    expect(reasoningFromThinking({ type: "enabled", effort: " " })).toMatchObject({ enabled: true, effort: "medium" });
  });

  it("names the parameter the caller actually sent", () => {
    try {
      reasoningFromEffort("banana", "reasoning.effort");
      expect.unreachable("an unmapped effort must be rejected");
    } catch (error) {
      expect((error as ApiError).param).toBe("reasoning.effort");
    }
    try {
      reasoningFromEffort("banana", "output_config.effort");
      expect.unreachable("an unmapped effort must be rejected");
    } catch (error) {
      expect((error as ApiError).param).toBe("output_config.effort");
    }
  });
});
