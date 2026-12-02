/**
 * Token accounting helpers shared by every API surface.
 */
import { EMPTY_USAGE, type Usage } from "../../types/internal.js";
import type { OpencodeTokenUsage } from "../../types/opencode.js";

export { EMPTY_USAGE };

/** Convert upstream token accounting into the normalised shape. */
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

/**
 * Rough token estimate used by `count_tokens`.
 *
 * The OpenCode API exposes no tokenizer endpoint, so the gateway reports an
 * approximation: characters / 4 with a floor of one token per message. The
 * response is documented as an estimate.
 */
export function estimateTokens(text: string): number {
  if (text.length === 0) return 0;
  return Math.max(1, Math.ceil(text.length / 4));
}

/** Estimate the prompt size of a rendered conversation. */
export function estimateConversationTokens(parts: string[]): number {
  return parts.reduce((total, part) => total + estimateTokens(part) + 4, 0);
}

function numberOrZero(value: unknown): number {
  return typeof value === "number" && Number.isFinite(value) ? value : 0;
}
