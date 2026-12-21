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

/**
 * Maximum combined length, in characters (UTF-16 code units, the unit
 * `String.prototype.length` measures), of all delimiters of one request.
 *
 * Named for the unit it enforces: the check sums `sequence.length`, not
 * `Buffer.byteLength(sequence)`, so a multi-byte delimiter counts once per
 * character. The previous name, `MAX_STOP_SEQUENCE_BYTES`, implied a UTF-8 byte
 * cap that was never applied. The documented limit (`docs/API.md`) is
 * characters.
 */
export const MAX_STOP_SEQUENCE_CHARS = 1024;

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

  if (total > MAX_STOP_SEQUENCE_CHARS) {
    throw ApiError.badRequest(
      `\`${param}\` may declare at most ${MAX_STOP_SEQUENCE_CHARS} characters across all entries; ` +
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
  /** KMP failure tables for the declared delimiters. */
  readonly #failure: readonly (readonly number[])[];
  /**
   * Length of the longest proper prefix of each delimiter that is a suffix of
   * `#pending`. Updated incrementally as deltas arrive and recomputed only after
   * a prefix is emitted.
   */
  readonly #states: number[];
  /** Text received but not forwarded yet. */
  #pending = "";
  #matched: string | undefined;

  constructor(sequences: readonly string[]) {
    // Empty entries are dropped for parity with the buffered
    // `truncateAtStopSequences`: an empty string matches at offset 0, so keeping
    // one would truncate every answer to nothing on the streamed path only.
    this.#sequences = sequences.filter((entry) => entry.length > 0);
    this.#failure = this.#sequences.map(failureTable);
    this.#states = this.#sequences.map(() => 0);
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
    this.#feedStates(delta);

    const hit = this.#earliestCompleteMatch();
    const activeStart = this.#earliestActiveStart();
    if (hit !== undefined && (activeStart === undefined || activeStart > hit.index)) {
      // No longer delimiter can still begin before this complete match (or at
      // the same index and finish later), so the match is final.
      const visible = this.#pending.slice(0, hit.index);
      this.#pending = "";
      this.#states.fill(0);
      this.#matched = hit.sequence;
      return visible;
    }

    // A suffix may still grow into an earlier (or longer, same-start)
    // delimiter. Only the prefix before the earliest such suffix is safe.
    const cut = activeStart ?? (hit !== undefined ? hit.index : this.#pending.length);
    if (cut <= 0) return "";
    const visible = this.#pending.slice(0, cut);
    this.#pending = this.#pending.slice(cut);
    this.#states.fill(0);
    this.#feedStates(this.#pending);
    return visible;
  }

  /**
   * Release the held suffix once the turn ends without a match.
   *
   * Nothing is released after a match: the streamed answer stops at the first
   * delimiter that completed.
   */
  finish(): string {
    if (this.#matched !== undefined) return "";
    const hit = this.#earliestCompleteMatch();
    if (hit === undefined) {
      const tail = this.#pending;
      this.#pending = "";
      this.#states.fill(0);
      return tail;
    }
    const tail = this.#pending.slice(0, hit.index);
    this.#pending = "";
    this.#states.fill(0);
    this.#matched = hit.sequence;
    return tail;
  }

  /**
   * Earliest start of a non-empty suffix that is a proper prefix of a declared
   * delimiter. Such a suffix may still complete into a match on a later delta,
   * so nothing at or after its start can be emitted yet.
   */
  #earliestActiveStart(): number | undefined {
    let earliest: number | undefined;
    const length = this.#pending.length;
    for (const state of this.#states) {
      if (state <= 0) continue;
      const start = length - state;
      if (earliest === undefined || start < earliest) earliest = start;
    }
    return earliest;
  }

  /** Advance every delimiter's KMP state over appended text. */
  #feedStates(text: string): void {
    for (let index = 0; index < text.length; index += 1) {
      const code = text.charCodeAt(index);
      for (let pattern = 0; pattern < this.#sequences.length; pattern += 1) {
        const sequence = this.#sequences[pattern] as string;
        const failure = this.#failure[pattern] as readonly number[];
        let state = this.#states[pattern] as number;
        while (state > 0 && sequence.charCodeAt(state) !== code) {
          state = failure[state - 1] as number;
        }
        if (sequence.charCodeAt(state) === code) state += 1;
        if (state === sequence.length) state = failure[sequence.length - 1] as number;
        this.#states[pattern] = state;
      }
    }
  }

  /** Earliest match; the longest sequence breaks a tie so the match is specific. */
  #earliestCompleteMatch(): { index: number; sequence: string } | undefined {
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

/** KMP prefix-function table for one delimiter. */
function failureTable(sequence: string): number[] {
  const table = new Array<number>(sequence.length).fill(0);
  let matched = 0;
  for (let index = 1; index < sequence.length; index += 1) {
    const code = sequence.charCodeAt(index);
    while (matched > 0 && sequence.charCodeAt(matched) !== code) {
      matched = table[matched - 1] as number;
    }
    if (sequence.charCodeAt(matched) === code) matched += 1;
    table[index] = matched;
  }
  return table;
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
