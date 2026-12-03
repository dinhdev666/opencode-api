import { describe, expect, it } from "vitest";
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
    expect(reasoningFromEffort("none")).toMatchObject({ enabled: false, disabled: true });
    expect(reasoningFromEffort(undefined)).toBeUndefined();
    expect(reasoningFromThinking({ type: "enabled", budget_tokens: 4_000 })).toEqual({
      enabled: true,
      budgetTokens: 4_000,
    });
    expect(reasoningFromThinking({ type: "disabled" })).toMatchObject({ enabled: false, disabled: true });
    expect(reasoningFromThinking({ type: "enabled" })).toMatchObject({ enabled: true, effort: "medium" });
    expect(reasoningFromThinking(undefined)).toBeUndefined();
  });
});