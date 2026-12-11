/**
 * Header helpers shared by every surface adapter.
 */
import type { FastifyRequest } from "fastify";

/**
 * Read a non-empty, trimmed request header.
 *
 * One implementation for all four surfaces: the copies in `responses.ts` and
 * `messages.ts` returned the value verbatim, and the untrimmed spelling feeds
 * `InternalRequest.conversationKey` / `agent` and therefore `deriveKey()`, so the
 * same logical header could produce a different sticky-session key depending on
 * the surface. A repeated header (Node exposes `string[]`) is read from its first
 * entry.
 */
export function headerValue(request: FastifyRequest, name: string): string | undefined {
  const raw = request.headers[name];
  if (typeof raw === "string") {
    const trimmed = raw.trim();
    return trimmed === "" ? undefined : trimmed;
  }
  if (Array.isArray(raw)) {
    const first = raw[0];
    return typeof first === "string" && first.trim() !== "" ? first.trim() : undefined;
  }
  return undefined;
}
