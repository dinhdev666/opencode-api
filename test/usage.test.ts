/**
 * Token accounting shared by every surface.
 *
 * `toUsage()` is the only conversion from the upstream `tokens` object into the
 * normalised `Usage`. The invariants pinned here are the ones the surfaces rely
 * on: upstream `output` excludes the thinking tokens, and the cache buckets are
 * reported separately from `input`, so `totalTokens` is the sum of the three
 * upstream token classes rather than any single surface's wire `total_tokens`.
 */
import { describe, expect, it } from "vitest";
import { EMPTY_USAGE, addUsage, estimateTokens, toUsage } from "../src/adapter/common/usage.js";

describe("toUsage", () => {
  it("sums input, output and thinking, and keeps the cache buckets separate", () => {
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
      // 21 + 9 + 4: upstream `output` does not include the thinking tokens, so
      // they are counted once here. The wire total is wider — 38 — because the
      // surfaces fold the cache buckets into the prompt (25) and add the
      // thinking tokens to the completion (13).
      totalTokens: 34,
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
      // Thinking tokens are counted even when the other two classes are unusable.
      totalTokens: 5,
    });
  });
});

describe("estimateTokens", () => {
  it("counts one token per CJK character, including Korean", () => {
    // Hangul syllables and jamo used to miss the CJK class, so a Korean prompt
    // was estimated at roughly a quarter of its real size.
    expect(estimateTokens("你好世界")).toBe(4);
    expect(estimateTokens("こんにちは")).toBe(5);
    expect(estimateTokens("안녕하세요")).toBe(5);
    expect(estimateTokens("한국어 텍스트입니다")).toBe(10);
    expect(estimateTokens("한")).toBe(1);
    // Hangul jamo (U+1100-U+11FF) and compatibility jamo (U+3130-U+318F).
    expect(estimateTokens("\u1100\u1101")).toBe(2);
    expect(estimateTokens("\u3131\u314f")).toBe(2);
  });

  it("keeps the Latin rule and the non-empty floor", () => {
    expect(estimateTokens("")).toBe(0);
    expect(estimateTokens("abcd")).toBe(1);
    expect(estimateTokens("a")).toBe(1);
    expect(estimateTokens("abcde")).toBe(2);
  });
});

describe("addUsage", () => {
  it("keeps the total equal to the summed parts", () => {
    const first = toUsage({ input: 10, output: 4, reasoning: 3, cache: { read: 1, write: 0 } });
    const second = toUsage({ input: 5, output: 6, reasoning: 2, cache: { read: 0, write: 1 } });
    const summed = addUsage(first, second);

    expect(summed.totalTokens).toBe(summed.inputTokens + summed.outputTokens + summed.reasoningTokens);
    expect(summed).toEqual({
      inputTokens: 15,
      outputTokens: 10,
      reasoningTokens: 5,
      cacheReadTokens: 1,
      cacheWriteTokens: 1,
      totalTokens: 30,
    });
  });
});
