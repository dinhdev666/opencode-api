/**
 * Token accounting shared by every surface.
 *
 * `toUsage()` is the only conversion from the upstream `tokens` object into the
 * normalised `Usage`, so the invariants the surfaces derive their wire values
 * from are pinned here: reasoning is a subset of output, and `totalTokens` is the
 * plain `prompt + completion` sum the OpenAI and Anthropic payloads document.
 */
import { describe, expect, it } from "vitest";
import { EMPTY_USAGE, addUsage, toUsage } from "../src/adapter/common/usage.js";

describe("toUsage", () => {
  it("counts reasoning inside output instead of adding it again", () => {
    const usage = toUsage({
      input: 21,
      output: 9,
      reasoning: 4,
      cache: { read: 3, write: 1 },
    });

    expect(usage).toEqual({
      inputTokens: 21,
      outputTokens: 9,
      reasoningTokens: 4,
      cacheReadTokens: 3,
      cacheWriteTokens: 1,
      // 21 + 9, not 21 + 9 + 4: every surface derives its wire `total_tokens` as
      // `prompt + completion` with the thinking tokens already inside output.
      totalTokens: 30,
    });
  });

  it("returns a fresh zeroed record when the upstream reports no tokens", () => {
    const usage = toUsage(undefined);
    expect(usage).toEqual(EMPTY_USAGE);
    // Never the frozen singleton: callers accumulate into it with `addUsage`.
    expect(usage).not.toBe(EMPTY_USAGE);
  });

  it("ignores values that are not finite numbers", () => {
    const usage = toUsage({
      input: Number.NaN,
      output: Number.POSITIVE_INFINITY,
      reasoning: 5,
      cache: { read: undefined as unknown as number, write: 2 },
    });
    expect(usage).toEqual({
      inputTokens: 0,
      outputTokens: 0,
      reasoningTokens: 5,
      cacheReadTokens: 0,
      cacheWriteTokens: 2,
      totalTokens: 0,
    });
  });
});

describe("addUsage", () => {
  it("keeps the total equal to the summed parts", () => {
    const first = toUsage({ input: 10, output: 4, reasoning: 3, cache: { read: 1, write: 0 } });
    const second = toUsage({ input: 5, output: 6, reasoning: 2, cache: { read: 0, write: 1 } });
    const summed = addUsage(first, second);

    expect(summed.totalTokens).toBe(summed.inputTokens + summed.outputTokens);
    expect(summed).toEqual({
      inputTokens: 15,
      outputTokens: 10,
      reasoningTokens: 5,
      cacheReadTokens: 1,
      cacheWriteTokens: 1,
      totalTokens: 25,
    });
  });
});
