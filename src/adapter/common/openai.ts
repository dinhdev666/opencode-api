/**
 * Helpers shared by the OpenAI-shaped surfaces.
 *
 * `/v1/chat/completions`, `/v1/completions`, `/v1/responses` and `/v1/models` all
 * render the same error taxonomy, the same surrogate for a failed upstream turn
 * and the same `created` timestamp unit; the copies had already drifted in their
 * JSDoc, so one fix could miss the other surfaces.
 */
import type { z } from "zod";
import { ApiError, toOpenAiError } from "../../errors.js";

/**
 * Build an in-stream OpenAI error frame.
 *
 * Headers are already committed by the time a mid-stream failure happens, so the
 * rate-limit hint that would normally be a `retry-after` header is carried in the
 * frame itself as the non-standard `retry_after_ms` field.
 */
export function openAiErrorFrame(error: ApiError): Record<string, unknown> {
  const body = toOpenAiError(error) as unknown as Record<string, unknown>;
  if (error.retryAfterMs !== undefined && error.retryAfterMs > 0) {
    body["retry_after_ms"] = error.retryAfterMs;
  }
  return body;
}

/**
 * Surrogate error for a turn the upstream ended with `finishReason: "error"`.
 *
 * The orchestrator does not carry the upstream error object on the terminal
 * `end` event, so every surface reports this stable `502 upstream_error`
 * surrogate. Without it a failed turn renders as a successful
 * `finish_reason: "stop"` (or an SSE stream that ends with `[DONE]`), which
 * callers treat as a completed answer.
 */
export function failedTurnError(): ApiError {
  return new ApiError(502, "upstream_error", "The upstream completion ended with an error.");
}

/** Render the first `zod` issue as the documented `400 invalid_request`. */
export function invalidRequestFromZod(error: z.ZodError): ApiError {
  const issue = error.issues[0];
  if (issue === undefined) return ApiError.badRequest("Invalid request body.", { code: "invalid_request" });
  const path = issue.path.map((segment) => String(segment)).join(".");
  return ApiError.badRequest(path === "" ? issue.message : `${issue.message} (at ${path})`, {
    code: "invalid_request",
    param: path === "" ? undefined : path,
  });
}

/** Unix seconds, the unit OpenAI's `created`/`created_at` fields use. */
export function unixSeconds(): number {
  return Math.floor(Date.now() / 1000);
}
