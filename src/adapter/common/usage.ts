/**
 * Token accounting helpers shared by every API surface.
 */
import { EMPTY_USAGE, type Usage } from "../../types/internal.js";
import { numberOrZero } from "../../util.js";
import type { OpencodeTokenUsage } from "../../types/opencode.js";

export { EMPTY_USAGE };

/**
 * Convert upstream token accounting into the normalised shape.
 *
 * Upstream reports `output` *without* the thinking tokens, and the cache buckets
 * separately from `input`. `totalTokens` is therefore the sum of the three
 * token classes upstream reports — input, output and thinking — and is **not**
 * the wire `total_tokens`: every surface builds its own prompt/completion pair
 * (`input + cache_read + cache_write` and `output + reasoning`, see
 * `docs/API.md` §Token accounting) and derives `total_tokens` from those, so the
 * cache buckets appear on the wire but not here.
 */
export function toUsage(tokens: OpencodeTokenUsage | undefined): Usage {
  if (!tokens) return { ...EMPTY_USAGE };
  const inputTokens = numberOrZero(tokens.input);
  const outputTokens = numberOrZero(tokens.output);
  const reasoningTokens = numberOrZero(tokens.reasoning);
  const cacheReadTokens = numberOrZero(tokens.cache?.read);
  const cacheWriteTokens = numberOrZero(tokens.cache?.write);
  return {
    inputTokens,
    outputTokens,
    reasoningTokens,
    cacheReadTokens,
    cacheWriteTokens,
    totalTokens: inputTokens + outputTokens + reasoningTokens,
  };
}

/**
 * Token totals in the shape OpenAI's usage objects report.
 *
 * The prompt includes both cache buckets and the completion includes reasoning,
 * so `promptTokens + completionTokens === totalTokens` on every OpenAI surface.
 * Anthropic's usage is deliberately different: its input excludes cache reads
 * and writes, so it must not use these totals.
 */
export interface OpenAiTokenTotals {
  promptTokens: number;
  completionTokens: number;
  totalTokens: number;
}

/** Compute the shared OpenAI prompt/completion/total arithmetic once. */
export function openAiTokenTotals(usage: Usage): OpenAiTokenTotals {
  const promptTokens = usage.inputTokens + usage.cacheReadTokens + usage.cacheWriteTokens;
  const completionTokens = usage.outputTokens + usage.reasoningTokens;
  return {
    promptTokens,
    completionTokens,
    totalTokens: promptTokens + completionTokens,
  };
}

/** Sum two usage records (used to accumulate multi-step agent turns). */
export function addUsage(left: Usage, right: Usage): Usage {
  return {
    inputTokens: left.inputTokens + right.inputTokens,
    outputTokens: left.outputTokens + right.outputTokens,
    reasoningTokens: left.reasoningTokens + right.reasoningTokens,
    cacheReadTokens: left.cacheReadTokens + right.cacheReadTokens,
    cacheWriteTokens: left.cacheWriteTokens + right.cacheWriteTokens,
    totalTokens: left.totalTokens + right.totalTokens,
  };
}

/** Characters of ordinary Latin text that fit in one token, on average. */
const LATIN_CHARS_PER_TOKEN = 4;

/**
 * Matches one CJK ideograph, kana, Hangul syllable or CJK punctuation mark.
 *
 * The ranges used to be a regular expression that was tested once per character
 * in the `count_tokens` hot path; the predicate below answers the same question
 * allocation-free. Korean was also missing: Hangul syllables and jamo are
 * one-token characters, so a Korean prompt was under-counted by roughly 4x.
 */
function isCjkCodePoint(codePoint: number): boolean {
  return (
    (codePoint >= 0x1100 && codePoint <= 0x11ff) || // Hangul jamo
    (codePoint >= 0x3000 && codePoint <= 0x303f) || // CJK punctuation
    (codePoint >= 0x3040 && codePoint <= 0x30ff) || // hiragana + katakana
    (codePoint >= 0x3130 && codePoint <= 0x318f) || // Hangul compatibility jamo
    (codePoint >= 0x3400 && codePoint <= 0x4dbf) || // CJK unification extension A
    (codePoint >= 0x4e00 && codePoint <= 0x9fff) || // CJK unified ideographs
    (codePoint >= 0xac00 && codePoint <= 0xd7af) || // Hangul syllables
    (codePoint >= 0xf900 && codePoint <= 0xfaff) || // CJK compatibility ideographs
    (codePoint >= 0xff00 && codePoint <= 0xffef) || // halfwidth and fullwidth forms
    (codePoint >= 0x20000 && codePoint <= 0x2ee5f) || // CJK extensions B–F and I
    (codePoint >= 0x2f800 && codePoint <= 0x2fa1f) || // CJK compatibility supplement
    (codePoint >= 0x30000 && codePoint <= 0x323af) // CJK extensions G–H
  );
}

/**
 * Rough token estimate used by `count_tokens`.
 *
 * The OpenCode API exposes no tokenizer endpoint, so the gateway reports an
 * approximation. A character/4 rule badly under-counts scripts where one
 * character is roughly one token — Japanese, Chinese and Korean prompts come out
 * up to four times too small, exactly where a caller uses the count to check a
 * budget — so the estimate splits the text: every CJK character counts as one
 * token, everything else as `LATIN_CHARS_PER_TOKEN` characters per token, and an
 * empty string is zero. The result is still documented as an estimate.
 */
export function estimateTokens(text: string): number {
  if (text.length === 0) return 0;

  let tokens = 0;
  let latinCharacters = 0;
  // Indexed scan instead of `for…of`: the iterator allocates a result object per
  // character, which measured 174-227 MB/s on this hot path (the whole body of
  // `count_tokens` is one to two passes over the request text). The surrogate
  // handling below keeps `for…of`'s semantics — an astral character counts once —
  // so a naive `charCodeAt` loop would double-count emoji as two non-CJK
  // characters, which is why the high-surrogate branch is explicit.
  for (let index = 0; index < text.length; index += 1) {
    const code = text.charCodeAt(index);
    if (code < 0x80) {
      latinCharacters += 1;
      continue;
    }
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = text.charCodeAt(index + 1);
      if (next >= 0xdc00 && next <= 0xdfff) {
        const codePoint = text.codePointAt(index) as number;
        index += 1;
        if (isCjkCodePoint(codePoint)) tokens += 1;
        else latinCharacters += 1;
      } else {
        latinCharacters += 1;
      }
      continue;
    }
    if (isCjkCodePoint(code)) {
      tokens += 1;
      continue;
    }
    latinCharacters += 1;
  }
  tokens += Math.ceil(latinCharacters / LATIN_CHARS_PER_TOKEN);
  return Math.max(1, tokens);
}

/** Estimate the prompt size of a rendered conversation. */
export function estimateConversationTokens(parts: string[]): number {
  return parts.reduce((total, part) => total + estimateTokens(part) + 4, 0);
}
