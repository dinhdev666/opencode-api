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
import type { InternalRequest } from "../../types/internal.js";
import { createToolBridge } from "../common/tools.js";
import { estimateConversationTokens, estimateTokens } from "../common/usage.js";
import { renderPromptPreamble } from "../../upstream/completion.js";
import {
  estimateMediaTokens,
  parseAnthropicCountTokensBody,
  toInternalRequest,
  unappliedGenerationKnobs,
  type AnthropicCountTokensBody,
} from "./messages.js";

/** Overhead charged per tool declaration, mirroring the message overhead. */
const TOOL_OVERHEAD_TOKENS = 4;

/**
 * Estimate the prompt size of a normalised Anthropic request.
 *
 * The conversation contributes one part per message (with the per-part overhead
 * built into `estimateConversationTokens`), then the sections `buildPrompt`
 * prepends — the tool-bridge instructions, the rendered response format and the
 * replayed transcript — are charged through `renderPromptSections()`, so the
 * estimate describes the prompt the gateway will really send.
 */
export function estimateRequestTokens(request: InternalRequest): number {
  const parts: string[] = [];
  for (const message of request.messages) {
    const fragments: string[] = [];
    if (message.text.length > 0) fragments.push(message.text);
    for (const call of message.toolCalls ?? []) {
      fragments.push(`${call.name} ${call.arguments}`);
    }
    parts.push(fragments.join("\n"));
  }

  const conversationTokens = estimateConversationTokens(parts);
  // The bridge decides what `buildPrompt` actually prepends: with
  // `tool_choice: "none"` it is inactive, so neither the instructions nor the
  // `## Available tools` schema block reach the prompt. Charging the schemas
  // regardless made a tool-less turn look 11 tokens more expensive than the
  // identical request without `tools`.
  //
  // `bridge.instructions` already renders every tool (name, description and JSON
  // Schema), so charging the per-tool text as well counted each schema twice —
  // a tool with a 60-property schema reported roughly double its real prompt
  // cost. The per-tool overhead survives, because the bridge adds a heading and
  // a blank line around every entry.
  const bridge = createToolBridge(request.tools, request.toolChoice);
  const overheadTokens = bridge.active ? request.tools.length * TOOL_OVERHEAD_TOKENS : 0;
  // Only the sections the message list cannot express: the conversation above is
  // already charged from `parts`, so adding the replayed transcript would scan
  // every message a second time and count the history twice.
  const preambleTokens = renderPromptPreamble(request.messages, bridge, request.responseFormat).reduce(
    (total, section) => total + estimateTokens(section),
    0,
  );

  // Counts are documented as "at least one token", never zero.
  return Math.max(1, conversationTokens + overheadTokens + preambleTokens);
}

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
    // looks like a five-token placeholder.
    const mediaTokens = estimateMediaTokens(body);

    // The same `x_opencode.unapplied` list `/v1/messages` reports: this endpoint
    // accepts the identical request schema, so `temperature`, `top_p`,
    // `max_tokens` and `service_tier` are just as inert here and the caller must
    // be able to see that instead of assuming they were applied.
    const unapplied = unappliedGenerationKnobs(internal);
    return reply.status(200).send({
      input_tokens: Math.max(1, estimateRequestTokens(internal) + mediaTokens),
      x_opencode: {
        estimated: true,
        method: mediaTokens > 0 ? "mixed+media" : "mixed",
        ...(unapplied.length > 0 ? { unapplied } : {}),
      },
    });
  });
}
