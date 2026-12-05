/**
 * Caller-supplied stop delimiters, shared by every surface that honours them.
 *
 * `stop` (`/v1/chat/completions`, `/v1/completions`) and `stop_sequences`
 * (`/v1/messages`) are enforced by the adapters themselves: the upstream agent
 * loop cannot be handed a delimiter, so the visible assistant text is truncated
 * at the first match. Each streaming filter re-scans its held lookahead window
 * — at most `longest delimiter - 1` characters plus the new delta — for every
 * declared sequence on every delta, and the buffered twin scans the whole answer
 * once, so both are linear in the number of declared sequences.
 *
 * Nothing used to bound that number or the length of one entry, while the
 * request body is allowed to be tens of megabytes: a request with 20 000
 * near-matching 64-byte sequences blocked the event loop for ~6 s on a 64 KiB
 * answer, stalling every concurrent turn. The caps below keep a legitimate
 * caller unchanged (real delimiters are a handful of short strings) and make
 * the per-delta cost bounded by `MAX_STOP_SEQUENCES * MAX_STOP_SEQUENCE_LENGTH`.
 *
 * Empty entries keep their historical meaning: they are dropped rather than
 * rejected, so a client that sends `[""]` is not broken by this change.
 */
import { ApiError } from "../../errors.js";

/** Maximum number of delimiters one request may declare. */
export const MAX_STOP_SEQUENCES = 16;

/** Maximum length, in characters, of one delimiter. */
export const MAX_STOP_SEQUENCE_LENGTH = 256;

/** Maximum combined length, in characters, of all delimiters of one request. */
export const MAX_STOP_SEQUENCE_BYTES = 1024;

/**
 * Normalise the `stop` / `stop_sequences` field of a request body.
 *
 * Accepts the two spellings the OpenAI surfaces allow (a single string or an
 * array) and returns the delimiters that should be enforced. An empty entry is
 * dropped, exactly as `normaliseStop()` used to do. `null` is accepted as
 * "absent" because the surfaces tolerate it on an optional field. An entry, a
 * count or a combined size past the documented caps is `400 invalid_request`
 * naming `param`, so the caller learns which field to shrink instead of paying
 * for a turn that then stalls the gateway.
 */
export function normaliseStopSequences(
  value: string | readonly string[] | null | undefined,
  param: string,
): string[] {
  if (value === undefined || value === null) return [];
  const entries = typeof value === "string" ? [value] : value;
  const sequences = entries.filter((entry) => entry.length > 0);

  if (sequences.length > MAX_STOP_SEQUENCES) {
    throw ApiError.badRequest(
      `\`${param}\` accepts at most ${MAX_STOP_SEQUENCES} entries; ${sequences.length} were supplied.`,
      { code: "invalid_request", param },
    );
  }

  let total = 0;
  for (const sequence of sequences) {
    if (sequence.length > MAX_STOP_SEQUENCE_LENGTH) {
      throw ApiError.badRequest(
        `\`${param}\` entries may be at most ${MAX_STOP_SEQUENCE_LENGTH} characters long.`,
        { code: "invalid_request", param },
      );
    }
    total += sequence.length;
  }

  if (total > MAX_STOP_SEQUENCE_BYTES) {
    throw ApiError.badRequest(
      `\`${param}\` may declare at most ${MAX_STOP_SEQUENCE_BYTES} characters across all entries; ` +
        `${total} were supplied.`,
      { code: "invalid_request", param },
    );
  }

  return sequences;
}