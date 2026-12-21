/**
 * Anthropic token-counting surface: `POST /v1/messages/count_tokens`.
 *
 * IMPORTANT — the count is an approximation. OpenCode exposes no tokenizer
 * endpoint (`POST /api/session/{id}/generate` is the closest thing and still
 * requires a live session), so the gateway cannot reproduce Anthropic's exact
 * tokenizer. Instead it reports a mixed estimate — one token per CJK character
 * and `characters / 4` for the rest (see `estimateTokens` and
 * `estimateConversationTokens` in `src/adapter/common/usage.ts`) — over the
 * rendered text of every message, the system prompt and the tool JSON schemas,
 * plus a small per-message overhead.
 *
 * Every response carries a non-standard `x_opencode` object that marks the value
 * as an estimate (`estimated: true`, `method: "mixed"`) so callers can decide
 * whether an approximate budget check is good enough for them.
 */
import type { FastifyInstance } from "fastify";

import type { AppContext } from "../../context.js";
import { createMediaBudget } from "../../media/resolve.js";
import { estimatePromptTokens } from "../../upstream/completion.js";
import {
  estimateMediaTokenBreakdown,
  parseAnthropicCountTokensBody,
  toInternalRequest,
  unappliedGenerationKnobs,
  type AnthropicCountTokensBody,
} from "./messages.js";

export function registerAnthropicCountTokenRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.post("/v1/messages/count_tokens", async (request, reply) => {
    const body: AnthropicCountTokensBody = parseAnthropicCountTokensBody(request.body);
    // Unknown models must still fail with 404 even though nothing is executed.
    const resolved = await ctx.models.resolve(body.model);

    const internal = await toInternalRequest(body, {
      ctx,
      model: resolved.canonical,
      variant: resolved.variant,
      resolveMedia: false,
    });

    // Inline media still costs prompt tokens even though it is never downloaded
    // here: charge the documented per-byte constant so a large image no longer
    // looks like a five-token placeholder. The estimate claims the same
    // attachment-count budget the real turn gets, so a block past `maxAttachments`
    // is omitted from the charge exactly as `/v1/messages` omits its bytes and
    // keeps only the placeholder (B-27).
    const media = estimateMediaTokenBreakdown(
      body,
      createMediaBudget({
        maxCount: ctx.config.maxAttachments,
        maxBytes: ctx.config.maxAttachmentBytes,
      }),
    );

    // The same `x_opencode.unapplied` list `/v1/messages` reports: this endpoint
    // accepts the identical request schema, so `temperature`, `top_p`,
    // `max_tokens` and `service_tier` are just as inert here and the caller must
    // be able to see that instead of assuming they were applied.
    const unapplied = unappliedGenerationKnobs(internal);
    const promptTokens = estimatePromptTokens(internal);
    const inputTokens = Math.max(1, promptTokens + media.tokens);
    // Report the per-modality breakdown only when the request declared media, so
    // a text-only count keeps the exact `{estimated, method}` shape.
    const breakdown =
      media.items > 0
        ? {
            prompt: promptTokens,
            ...media.breakdown,
            media: media.tokens,
            total: inputTokens,
          }
        : undefined;
    return reply.status(200).send({
      input_tokens: inputTokens,
      x_opencode: {
        estimated: true,
        method: media.tokens > 0 ? "mixed+media" : "mixed",
        ...(breakdown !== undefined ? { breakdown } : {}),
        ...(unapplied.length > 0 ? { unapplied } : {}),
      },
    });
  });
}
