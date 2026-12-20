/**
 * OpenAI Responses token-counting surface: `POST /v1/responses/input_tokens`.
 *
 * The real endpoint answers how many tokens the `input` of a Responses request
 * would occupy, so an SDK can pre-flight a context budget. OpenCode exposes no
 * tokenizer endpoint, so the gateway reports the same mixed estimate
 * `POST /v1/messages/count_tokens` does (one token per CJK character,
 * `characters / 4` for the rest — see `estimateTokens()`), over the text the
 * Responses surface would render into the prompt: the `instructions`, every text
 * part of every input item, the arguments of a replayed `function_call`, the
 * output of a `function_call_output` and the tool declarations.
 *
 * The response carries the non-standard `x_opencode` marker
 * (`estimated: true`) so a caller can tell the number apart from a real
 * tokenizer's answer, exactly like the Anthropic counting surface.
 */
import type { FastifyInstance } from "fastify";
import { z } from "zod";

import type { AppContext } from "../../context.js";
import { ApiError } from "../../errors.js";
import { stripNullFields } from "../common/request.js";
import { estimateConversationTokens, estimateTokens } from "../common/usage.js";

/**
 * Request schema.
 *
 * Deliberately narrower than `/v1/responses`: this endpoint only needs the parts
 * that contribute prompt text. `input` is required (the real endpoint requires it,
 * and `/v1/responses` here rejects a missing one) but stays permissive about its
 * shape (`unknown`) because the Responses surface accepts many item forms and
 * rejecting an item that the real route would run would be worse than
 * over-counting it; only the text-bearing fields are read.
 */
const inputTokensRequest = z.object({
  model: z.string().min(1),
  input: z.union([
    z.string().refine((value) => value.trim().length > 0, {
      message: "`input` must contain non-whitespace text.",
    }),
    z.array(z.unknown()).min(1),
  ]),
  instructions: z.string().optional(),
  tools: z
    .array(
      z.object({
        type: z.literal("function"),
        name: z.string(),
        description: z.string().optional(),
        parameters: z.record(z.string(), z.unknown()).optional(),
        strict: z.boolean().optional(),
      }),
    )
    .optional(),
});

/** Optional top-level fields OpenAI SDKs commonly serialise as `null`. */
const NULL_MEANS_UNSET_FIELDS: ReadonlySet<string> = new Set(["instructions", "tools"]);

/** Overhead charged per input item, mirroring the message overhead. */
const ITEM_OVERHEAD_TOKENS = 4;

/** Read the text of a Responses content part, if it carries any. */
function partText(part: unknown): string {
  if (typeof part === "string") return part;
  if (typeof part !== "object" || part === null) return "";
  const record = part as Record<string, unknown>;
  if (typeof record["text"] === "string") return record["text"];
  if (typeof record["refusal"] === "string") return record["refusal"];
  // A `function_call` or `refusal` part, or a nested object that carries text.
  if (typeof record["content"] === "string") return record["content"];
  return "";
}

/** Concatenate every text-bearing field of one Responses input item. */
function itemText(item: unknown): string {
  if (typeof item === "string") return item;
  if (typeof item !== "object" || item === null) return "";
  const record = item as Record<string, unknown>;
  const fragments: string[] = [];

  const content = record["content"];
  if (typeof content === "string") fragments.push(content);
  else if (Array.isArray(content)) {
    for (const part of content) {
      const text = partText(part);
      if (text.length > 0) fragments.push(text);
    }
  }

  // A replayed tool call: the arguments are prompt text even though they are not
  // a content part.
  if (typeof record["arguments"] === "string") fragments.push(record["arguments"]);
  if (typeof record["name"] === "string" && record["type"] === "function_call") fragments.push(record["name"]);

  // A tool result: `output` is either a string or an array of parts.
  const output = record["output"];
  if (typeof output === "string") fragments.push(output);
  else if (Array.isArray(output)) {
    for (const part of output) {
      const text = partText(part);
      if (text.length > 0) fragments.push(text);
    }
  }

  // A replayed reasoning item: the summary is what the prompt carries.
  const summary = record["summary"];
  if (Array.isArray(summary)) {
    for (const part of summary) {
      const text = partText(part);
      if (text.length > 0) fragments.push(text);
    }
  }

  return fragments.join("\n");
}

/** Estimate the prompt size of one Responses `input_tokens` request. */
function estimateResponsesInputTokens(body: {
  input?: string | readonly unknown[];
  instructions?: string;
  tools?: readonly { name: string; description?: string; parameters?: Record<string, unknown> }[];
}): number {
  const parts: string[] = [];
  if (typeof body.instructions === "string" && body.instructions.length > 0) parts.push(body.instructions);

  const input = body.input;
  if (typeof input === "string") parts.push(input);
  else if (Array.isArray(input)) {
    for (const item of input) {
      const text = itemText(item);
      if (text.length > 0) parts.push(text);
    }
  }

  const conversationTokens = estimateConversationTokens(parts);
  const toolTokens = (body.tools ?? []).reduce(
    (total, tool) =>
      total + estimateTokens(`${tool.name}\n${tool.description ?? ""}\n${JSON.stringify(tool.parameters ?? {})}`),
    0,
  );
  // The endpoint is documented as "at least one token", never zero.
  return Math.max(1, conversationTokens + toolTokens + (body.tools?.length ?? 0) * ITEM_OVERHEAD_TOKENS);
}

export function registerOpenAiInputTokenRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.post("/v1/responses/input_tokens", async (request, reply) => {
    const parsed = inputTokensRequest.safeParse(stripNullFields(request.body, NULL_MEANS_UNSET_FIELDS));
    if (!parsed.success) {
      const issue = parsed.error.issues[0];
      const param = typeof issue?.path[0] === "string" ? String(issue.path[0]) : undefined;
      // Same taxonomy every other route uses, so the surface adapter renders the
      // documented OpenAI error shape.
      throw ApiError.badRequest(issue?.message ?? "Invalid request.", {
        code: "invalid_request",
        ...(param !== undefined ? { param } : {}),
      });
    }

    // Unknown models must fail with 404 even though nothing is executed, exactly
    // like `/v1/messages/count_tokens`.
    await ctx.models.resolve(parsed.data.model);

    const inputTokens = estimateResponsesInputTokens(parsed.data);
    return reply.status(200).send({
      object: "response.input_tokens",
      input_tokens: inputTokens,
      x_opencode: { estimated: true, method: "mixed" },
    });
  });
}
