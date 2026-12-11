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

/**
 * Streaming `stop` enforcement, shared by every surface that honours delimiters.
 *
 * The gateway cannot hand a delimiter to the OpenCode agent, so the filter holds
 * text back instead: everything older than the delimiter window is safe to emit,
 * and a match that completes later only suppresses the text that is still held.
 * `push()` returns exactly the text that became safe to emit with this call, so a
 * surface emits only new text and never an empty frame.
 *
 * The withheld window is `longest delimiter - 1 + delta.length`, not the delimiter
 * window alone: a match can also start inside the text this very delta
 * contributed, or across a boundary where an earlier delta was already emitted,
 * and holding only `longest - 1` let the streamed answer contain characters the
 * buffered `truncateAtStopSequences()` scan drops. Holding the delta as well makes
 * the two paths byte-identical and keeps `#pending` bounded by one delta plus the
 * delimiter window.
 *
 * `finish()` releases whatever is still held (a match that never completed) and
 * returns the sequence that ended the turn — or `undefined` — so the Anthropic
 * surface can report `stop_sequence`.
 */
export class StopSequenceFilter {
  readonly #sequences: readonly string[];
  readonly #hold: number;
  /** Text received but not forwarded yet, minus the already-sent prefix. */
  #pending = "";
  /** Characters of `#pending` already emitted on the wire. */
  #sent = 0;
  #matched: string | undefined;

  constructor(sequences: readonly string[]) {
    // Empty entries are dropped for parity with the buffered
    // `truncateAtStopSequences`: an empty string matches at offset 0, so keeping
    // one would truncate every answer to nothing on the streamed path only.
    this.#sequences = sequences.filter((entry) => entry.length > 0);
    this.#hold = Math.max(0, this.#sequences.reduce((longest, entry) => Math.max(longest, entry.length), 0) - 1);
  }

  /** True once a delimiter was seen; later text is dropped. */
  get matched(): boolean {
    return this.#matched !== undefined;
  }

  /** The delimiter that ended the turn, once one has matched. */
  get matchedSequence(): string | undefined {
    return this.#matched;
  }

  /** Feed a text delta; returns the text that became safe to emit. */
  push(delta: string): string {
    if (this.#matched !== undefined || delta.length === 0) return "";
    this.#pending += delta;

    const hit = this.#earliestMatch();
    if (hit !== undefined) {
      // The match can start inside text that was already emitted, and bytes on
      // the wire cannot be taken back. The filter stops forwarding from here on:
      // nothing more is returned, and `finish()` releases only what is still
      // unsent. Dropping `#pending` keeps the held text bounded.
      const visible = this.#pending.slice(0, hit.index);
      this.#pending = "";
      this.#sent = 0;
      this.#matched = hit.sequence;
      return visible;
    }

    return this.#release();
  }

  /**
   * Release the held suffix once the turn ends without a match.
   *
   * Nothing is released after a match: the streamed answer stops at the first
   * delimiter that completed.
   */
  finish(): string {
    if (this.#matched !== undefined) return "";
    const tail = this.#pending.slice(this.#sent);
    this.#pending = "";
    this.#sent = 0;
    return tail;
  }

  /**
   * Emit the prefix of `#pending` that no later delta can turn into a match, and
   * drop the part of `#pending` that is already on the wire.
   *
   * A delimiter can only start within the last `longest - 1` characters received
   * (the `#hold` window), so everything before `#pending.length - #hold` is safe.
   * `#sent` (the characters of `#pending` already emitted) is re-scanned rather
   * than dropped: a match may start inside it, and forgetting that prefix would
   * duplicate text the caller already has. Only the prefix older than `#hold` —
   * which can never become part of a match — is discarded.
   */
  #release(): string {
    const released = Math.max(0, this.#pending.length - this.#hold);
    const emitted = released > this.#sent ? this.#pending.slice(this.#sent, released) : "";
    if (released > 0) {
      // `released` never exceeds the safe prefix, so the discarded characters
      // cannot be part of a future match and the withheld window is untouched.
      this.#pending = this.#pending.slice(released);
      this.#sent = 0;
    } else {
      this.#sent = released;
    }
    return emitted;
  }

  /** Earliest match; the longest sequence breaks a tie so the match is specific. */
  #earliestMatch(): { index: number; sequence: string } | undefined {
    let best: { index: number; sequence: string } | undefined;
    for (const sequence of this.#sequences) {
      const index = this.#pending.indexOf(sequence);
      if (index === -1) continue;
      if (
        best === undefined ||
        index < best.index ||
        (index === best.index && sequence.length > best.sequence.length)
      ) {
        best = { index, sequence };
      }
    }
    return best;
  }
}

/**
 * Apply `stop_sequences` to a complete assistant text.
 *
 * The buffered twin of `StopSequenceFilter`: both return the same visible text for
 * the same turn.
 */
export function truncateAtStopSequences(text: string, sequences: readonly string[] | undefined): string {
  if (sequences === undefined || sequences.length === 0) return text;
  let first = -1;
  for (const sequence of sequences) {
    if (sequence.length === 0) continue;
    const at = text.indexOf(sequence);
    if (at !== -1 && (first === -1 || at < first)) first = at;
  }
  return first === -1 ? text : text.slice(0, first);
}