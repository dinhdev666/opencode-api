/**
 * OpenAI Responses token-counting surface: `POST /v1/responses/input_tokens`.
 *
 * The real endpoint answers how many tokens the `input` of a Responses request
 * would occupy, so an SDK can pre-flight a context budget. OpenCode exposes no
 * tokenizer endpoint, so the gateway reports the same mixed estimate
 * `POST /v1/messages/count_tokens` does (one token per CJK character,
 * `characters / 4` for the rest — see `estimateTokens()`), over the text the
 * Responses surface would render into the prompt: the `instructions` plus any
 * verbosity directive, every text-bearing input item the renderer keeps, and the
 * tool declarations.
 *
 * Request parsing and the text extraction live in `responses.ts` and are shared
 * with the run route (B-20, I-02): the two endpoints accept exactly the same
 * items, tools and options, and the estimate counts only what the renderer
 * actually sends (reasoning replay and item references are dropped by both).
 *
 * Multimodal parts are charged by a documented conservative heuristic
 * (`RESPONSES_MEDIA_HEURISTIC`) because their bytes are often in the request
 * while dimensions, duration and document layout are not. The response then
 * carries a `breakdown` under `x_opencode` naming the prompt, per-modality and
 * media totals; a text-only request keeps the original shape without it.
 *
 * The response carries the non-standard `x_opencode` marker
 * (`estimated: true`) so a caller can tell the number apart from a real
 * tokenizer's answer, exactly like the Anthropic counting surface.
 */
import type { FastifyInstance } from "fastify";

import type { AppContext } from "../../context.js";
import { createMediaBudget, type MediaBudget } from "../../media/resolve.js";
import { isDataUri } from "../common/media.js";
import { estimateResponsesInputTokens, parseResponsesRequest, planResponsesInput } from "./responses.js";
import type { ResponsesRequest } from "./responses.js";

type ResponsesInput = Exclude<ResponsesRequest["input"], string>;
type ResponsesItem = ResponsesInput[number];
type ResponsesMessageContent = Extract<ResponsesItem, { role: string }>["content"];
type ResponsesContentPart = Exclude<ResponsesMessageContent, string>[number];
type ResponsesOutput = Extract<ResponsesItem, { type: "function_call_output" }>["output"];
type ResponsesMediaPart = Extract<
  ResponsesContentPart,
  { type: "input_image" | "input_file" | "input_audio" | "video_url" }
>;

/**
 * Documented heuristic constants for the multimodal input-token estimate.
 *
 * These are deterministic bounds, not a tokenizer. Images pay a low-detail
 * baseline plus a per-byte rate; audio and video pay the per-byte rate; inline
 * textual documents pay one token per four bytes (the same Latin text ratio the
 * shared text estimator uses) while binary documents pay the media rate. Every
 * per-item charge is capped, so one huge payload cannot dominate the estimate
 * or the endpoint's work. Media whose bytes are not in the request (a remote
 * URL) gets a fixed per-modality fallback: the count endpoint never fetches it.
 */
export const RESPONSES_MEDIA_HEURISTIC = Object.freeze({
  imageBaseTokens: 85,
  bytesPerToken: 750,
  documentTextBytesPerToken: 4,
  maxImageTokens: 8_192,
  maxDocumentTokens: 131_072,
  maxAudioTokens: 32_768,
  maxVideoTokens: 65_536,
  remoteImageTokens: 1_024,
  remoteFileTokens: 4_096,
  remoteAudioTokens: 4_096,
  remoteVideoTokens: 16_384,
});

export type ResponsesMediaModality = "image" | "document" | "audio" | "video";

export interface ResponsesMediaTokenEstimate {
  /** Declared media parts, including ones the attachment-count budget omits. */
  items: number;
  tokens: number;
  breakdown: {
    image: number;
    document: number;
    audio: number;
    video: number;
    total: number;
  };
}

/** Media-carrying part of a validated Responses request. */
function isResponsesMediaPart(part: ResponsesContentPart): part is ResponsesMediaPart {
  return (
    part.type === "input_image" ||
    part.type === "input_file" ||
    part.type === "input_audio" ||
    part.type === "video_url"
  );
}

/**
 * Media parts the renderer would resolve, in the order `planResponsesInput()`
 * creates their drafts: message items in order, then any media inside a
 * `function_call_output` array (which rides on a synthetic user turn). Parts on
 * non-message items and dropped reasoning/item references carry no media.
 */
function collectResponsesMediaParts(input: ResponsesInput): ResponsesMediaPart[] {
  const parts: ResponsesMediaPart[] = [];
  for (const item of input) {
    if (item.type === "function_call_output") {
      const output: ResponsesOutput = item.output;
      if (Array.isArray(output)) {
        for (const part of output) {
          if (isResponsesMediaPart(part)) parts.push(part);
        }
      }
      continue;
    }
    if (item.type === "function_call" || item.type === "item_reference" || item.type === "reasoning") continue;
    if (typeof item.role !== "string" || !Array.isArray(item.content)) continue;
    for (const part of item.content) {
      if (isResponsesMediaPart(part)) parts.push(part);
    }
  }
  return parts;
}

/** Decoded length of a base64 payload without allocating the decoded bytes. */
function base64DecodedBytes(payload: string): number {
  const cleaned = payload.replace(/\s+/g, "");
  const withoutPadding = cleaned.replace(/={1,2}$/, "");
  return Math.floor((withoutPadding.length * 3) / 4);
}

interface ParsedDataUri {
  payload: string;
  base64: boolean;
  mime: string | undefined;
}

function parseDataUri(value: string): ParsedDataUri | undefined {
  const match = /^data:([^,]*),([\s\S]*)$/i.exec(value);
  if (match === null) return undefined;
  const meta = match[1] ?? "";
  const payload = match[2] ?? "";
  const declared = meta.split(";")[0]?.trim().toLowerCase();
  return {
    payload,
    base64: /;base64(?:;|$)/i.test(meta),
    mime: declared !== undefined && declared.includes("/") ? declared : undefined,
  };
}

/**
 * Decoded bytes of an inline field, or `undefined` for a remote URL.
 *
 * `mode: "data"` accepts the bare base64 payloads `file_data` and
 * `input_audio.data` allow; `mode: "url"` accepts only a `data:` URI and treats
 * everything else as remote. The count endpoint never fetches remote media.
 */
function inlineBytes(value: string | undefined, mode: "url" | "data"): number | undefined {
  if (value === undefined || value.length === 0) return undefined;
  if (isDataUri(value)) {
    const parsed = parseDataUri(value);
    if (parsed === undefined) return undefined;
    // Non-base64 data URIs are text payloads; their escaped length is a
    // deterministic upper bound on the decoded byte count.
    return parsed.base64 ? base64DecodedBytes(parsed.payload) : parsed.payload.length;
  }
  return mode === "data" ? base64DecodedBytes(value) : undefined;
}

function dataUriMime(value: string | undefined): string | undefined {
  return value !== undefined && isDataUri(value) ? parseDataUri(value)?.mime : undefined;
}

function urlOf(value: string | { url: string } | undefined): string | undefined {
  if (value === undefined) return undefined;
  return typeof value === "string" ? value : value.url;
}

const TEXT_MIME = new RegExp(
  "^(?:text\\/|application\\/(?:json|xml|javascript|ecmascript|x-javascript|x-ndjson|" +
    "ndjson|ld\\+json|yaml|x-yaml|csv|markdown|x-markdown))",
  "i",
);
const TEXT_EXTENSION = new RegExp(
  "\\.(?:txt|text|md|markdown|csv|tsv|json|jsonl|ndjson|xml|html?|xhtml|yaml|yml|toml|ini|cfg|conf|" +
    "log|sql|js|mjs|cjs|ts|tsx|jsx|py|rb|go|rs|java|kt|kts|c|h|cc|cpp|hpp|cs|php|sh|bash|zsh|css|" +
    "scss|sass|less|vue|svelte|graphql|gql)$",
  "i",
);

function isTextLikeDocument(mime: string | undefined, filename: string | undefined): boolean {
  if (mime !== undefined && TEXT_MIME.test(mime)) return true;
  return filename !== undefined && TEXT_EXTENSION.test(filename);
}

function imageTokens(bytes: number | undefined): number {
  if (bytes === undefined) return RESPONSES_MEDIA_HEURISTIC.remoteImageTokens;
  const estimate =
    RESPONSES_MEDIA_HEURISTIC.imageBaseTokens + Math.ceil(bytes / RESPONSES_MEDIA_HEURISTIC.bytesPerToken);
  return Math.min(RESPONSES_MEDIA_HEURISTIC.maxImageTokens, Math.max(1, estimate));
}

function byteMediaTokens(bytes: number | undefined, max: number, remote: number): number {
  if (bytes === undefined) return remote;
  return Math.min(max, Math.max(1, Math.ceil(bytes / RESPONSES_MEDIA_HEURISTIC.bytesPerToken)));
}

function documentTokens(bytes: number | undefined, textLike: boolean): number {
  if (bytes === undefined) return RESPONSES_MEDIA_HEURISTIC.remoteFileTokens;
  const perToken = textLike
    ? RESPONSES_MEDIA_HEURISTIC.documentTextBytesPerToken
    : RESPONSES_MEDIA_HEURISTIC.bytesPerToken;
  return Math.min(RESPONSES_MEDIA_HEURISTIC.maxDocumentTokens, Math.max(1, Math.ceil(bytes / perToken)));
}

function estimateMediaPart(part: ResponsesMediaPart): { modality: ResponsesMediaModality; tokens: number } {
  switch (part.type) {
    case "input_image": {
      const url = urlOf(part.image_url);
      return { modality: "image", tokens: imageTokens(inlineBytes(url, "url")) };
    }
    case "input_file": {
      const { file_data: fileData, file_url: fileUrl, filename } = part;
      let bytes: number | undefined;
      let mime: string | undefined;
      // The same precedence as `messageDraft()`/`resolveAttachment()`: a data
      // URI wins over a bare base64 payload, which wins over a remote URL.
      if (fileUrl !== undefined && isDataUri(fileUrl)) {
        bytes = inlineBytes(fileUrl, "url");
        mime = dataUriMime(fileUrl);
      } else if (fileData !== undefined) {
        bytes = inlineBytes(fileData, "data");
        mime = dataUriMime(fileData);
      } else if (fileUrl !== undefined) {
        bytes = inlineBytes(fileUrl, "url");
        mime = dataUriMime(fileUrl);
      }
      return {
        modality: "document",
        tokens: documentTokens(bytes, isTextLikeDocument(mime, filename)),
      };
    }
    case "input_audio": {
      return {
        modality: "audio",
        tokens: byteMediaTokens(
          inlineBytes(part.input_audio.data, "data"),
          RESPONSES_MEDIA_HEURISTIC.maxAudioTokens,
          RESPONSES_MEDIA_HEURISTIC.remoteAudioTokens,
        ),
      };
    }
    case "video_url": {
      return {
        modality: "video",
        tokens: byteMediaTokens(
          inlineBytes(urlOf(part.video_url), "url"),
          RESPONSES_MEDIA_HEURISTIC.maxVideoTokens,
          RESPONSES_MEDIA_HEURISTIC.remoteVideoTokens,
        ),
      };
    }
  }
}

/**
 * Estimate what the media parts of a validated Responses request add to the
 * input-token count (F-07).
 *
 * The walk mirrors the real renderer's draft order and claims one slot per part
 * from the same attachment-count budget `/v1/responses` passes to
 * `resolveMessageMedia()`, so a part past `maxAttachments` is omitted from the
 * charge just like its bytes are omitted from the real turn. The byte side of
 * the budget is not simulated; no payload is fetched or decoded.
 */
export function estimateResponsesMediaTokens(
  body: ResponsesRequest,
  budget: MediaBudget = createMediaBudget({ maxCount: Number.MAX_SAFE_INTEGER, maxBytes: Number.MAX_SAFE_INTEGER }),
): ResponsesMediaTokenEstimate {
  const breakdown = { image: 0, document: 0, audio: 0, video: 0 };
  if (typeof body.input === "string") {
    return { items: 0, tokens: 0, breakdown: { ...breakdown, total: 0 } };
  }
  let items = 0;
  for (const part of collectResponsesMediaParts(body.input)) {
    items += 1;
    if (!budget.claimSlot()) continue;
    const measured = estimateMediaPart(part);
    breakdown[measured.modality] += measured.tokens;
  }
  const tokens = breakdown.image + breakdown.document + breakdown.audio + breakdown.video;
  return { items, tokens, breakdown: { ...breakdown, total: tokens } };
}

export function registerOpenAiInputTokenRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.post("/v1/responses/input_tokens", async (request, reply) => {
    // The same pure validation `/v1/responses` runs: schema, item
    // discriminators, supported options, renderable input, `tools.strict`,
    // `reasoning.effort` and `text.format.strict`. Nothing is executed and no
    // media is fetched.
    const body = parseResponsesRequest(request.body ?? {});
    // Validate the media shapes exactly as the run route does (unsupported
    // `file_id` references, bad detail values, missing file sources) without
    // resolving or fetching anything.
    if (typeof body.input !== "string") planResponsesInput(body.input);

    // Unknown models must fail with 404 even though nothing is executed, exactly
    // like `/v1/messages/count_tokens`.
    await ctx.models.resolve(body.model);

    const promptTokens = estimateResponsesInputTokens(body);
    const media = estimateResponsesMediaTokens(
      body,
      createMediaBudget({
        maxCount: ctx.config.maxAttachments,
        maxBytes: ctx.config.maxAttachmentBytes,
      }),
    );
    const inputTokens = promptTokens + media.tokens;
    // The breakdown is additive and omitted for a text-only request, which keeps
    // the documented `{estimated, method}` shape unchanged.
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
      object: "response.input_tokens",
      input_tokens: inputTokens,
      x_opencode: {
        estimated: true,
        method: media.tokens > 0 ? "mixed+media" : "mixed",
        ...(breakdown !== undefined ? { breakdown } : {}),
      },
    });
  });
}
