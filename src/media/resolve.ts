/**
 * Media resolution.
 *
 * Clients can reference media four ways: a `data:` URI, a bare base64 payload, a
 * remote `http(s)` URL, or (when explicitly enabled) a server-side file path.
 * Everything is normalised into an in-memory `Attachment` carrying base64 bytes,
 * a MIME type and an inferred category.
 *
 * OpenCode's prompt API only accepts `data:` and `file://` URIs, so remote media
 * and local files are always inlined here rather than forwarded by reference.
 *
 * All reads are bounded by `config.maxAttachmentBytes`, and remote fetches are
 * streamed with a hard cap so a hostile or accidental large response cannot
 * exhaust memory.
 *
 * Local-file containment (opt-in through `OPENCODE_ALLOW_LOCAL_FILES`) resolves
 * the requested path with `realpath`, checks it against `allowedFileRoots`, and
 * then reads through a single handle opened with `O_NOFOLLOW`, so a final
 * component swapped for a symlink after the check cannot redirect the read. On
 * Windows, where the flag is `0`, the final component is additionally rejected
 * when `lstat()` reports a symlink/junction and the opened handle's `dev`/`ino`
 * are compared with the pre-open `lstat()` so a swap between the two is caught.
 * Residual risks that remain, by design: a hard link created inside an allowed
 * root still reaches the outside inode, and a parent directory can be swapped
 * between `realpath` and `open`. Node exposes no
 * `openat2`/`RESOLVE_BENEATH`, so the allowed roots must not contain untrusted
 * writers.
 */
import { constants as fsConstants } from "node:fs";
import type { LookupAddress } from "node:dns";
import dns from "node:dns/promises";
import fsp from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import http from "node:http";
import https from "node:https";
import net from "node:net";
import path from "node:path";
import type { Config } from "../config.js";
import { ApiError } from "../errors.js";
import { createLogger } from "../logger.js";
import type { Attachment } from "../types/internal.js";
import { kindFromMime, mimeFromFileName, normalise, normaliseMimeType, sniffMime } from "./mime.js";

/**
 * Minimal logging surface used for media diagnostics.
 *
 * The caller-visible error must not carry transport detail (SEC-02), so the
 * errno, the URL and the HTTP status are written to the server-side log at
 * `debug` instead. The shape is a structural subset of the process logger, so a
 * host (or a test) can install any compatible sink with `setMediaLogger()`
 * without this module depending on its type.
 */
export interface MediaLogger {
  debug(obj: Record<string, unknown>, message: string): void;
}

let mediaLogger: MediaLogger | undefined;

/**
 * Install the logger used for media diagnostics.
 *
 * The media module is resolved before the process logger exists, so the host
 * wires this once at startup (`setMediaLogger(ctx.log)`); with nothing injected,
 * the first failure lazily builds an equivalent logger from the running `Config`
 * (see `logMediaDebug`). The diagnostics are debug detail, never a contract.
 */
export function setMediaLogger(logger: MediaLogger | undefined): void {
  mediaLogger = logger;
}

/** One lazily built fallback logger per configuration object. */
const fallbackLoggers = new WeakMap<Config, MediaLogger>();

/** Server-side diagnostics for a media failure; never caller-visible. */
function logMediaDebug(config: Config, details: Record<string, unknown>, message: string): void {
  let logger = mediaLogger;
  if (logger === undefined) {
    logger = fallbackLoggers.get(config);
    if (logger === undefined) {
      // Plain JSON on purpose: the pretty transport starts a worker thread, and
      // this logger is only ever built on a failure path.
      const built = createLogger({ ...config, logPretty: false });
      logger = { debug: (obj, text) => built.debug(obj, text) };
      fallbackLoggers.set(config, logger);
    }
  }
  logger.debug(details, message);
}

/**
 * A URL without its credentials, for a message, a log line or a prompt hint.
 *
 * `URL.toString()` keeps a `user:password@` userinfo component, which the
 * request itself never sends (`requestMedia()` sets `host` from `url.host` and
 * no `auth`), so interpolating it would leak a secret the download never used.
 * The query string is dropped for the same reason: a signed URL's credential
 * travels there. Exported so the Anthropic placeholder renders the same
 * `host + pathname` instead of the raw `source.url` (P-07).
 */
export function describeUrl(url: URL): string {
  return `${url.host}${url.pathname}`;
}

/**
 * Short, credential-free description of a raw `Location` header.
 *
 * The value is not a `URL` (it is logged precisely when it failed to parse), so
 * the userinfo and the query string are removed textually before the head is
 * kept: a signed URL's credential travels in the query and a proxy password in
 * the userinfo, and both used to reach the log verbatim.
 */
function describeLocationHeader(value: string): string {
  const withoutUserinfo = value.replace(/^([a-zA-Z][a-zA-Z0-9+.-]*:\/\/)[^/?#]*@/, "$1");
  const withoutQuery = withoutUserinfo.split(/[?#]/)[0] ?? "";
  return withoutQuery.length > 200 ? `${withoutQuery.slice(0, 200)}…` : withoutQuery;
}

/**
 * Short, non-reflective description of a transport failure for the server log.
 *
 * `error.message` is deliberately not used: it embeds the remote body of a
 * non-HTTP port ("Parse Error: Expected HTTP/, RTSP/ or ICE/"), which is exactly
 * the transport detail the caller-visible message must not carry.
 */
function transportErrorReason(error: unknown): string {
  if (error instanceof Error && error.name === "AbortError") return "aborted";
  if (typeof error === "object" && error !== null) {
    const code = (error as NodeJS.ErrnoException).code;
    if (typeof code === "string" && code !== "") return code;
  }
  if (error instanceof Error) return error.name;
  return "unknown error";
}

export interface MediaSource {
  /** Full `data:<mime>;base64,<payload>` URI. */
  dataUri?: string;
  /** Bare base64 payload (no `data:` prefix). */
  base64?: string;
  /** Declared MIME type; sniffed when absent. */
  mime?: string;
  /** Remote `http(s)` URL, fetched by the gateway. */
  url?: string;
  /** Local filesystem path; requires `OPENCODE_ALLOW_LOCAL_FILES=true`. */
  path?: string;
  /** File name hint, used for MIME inference and logging. */
  name?: string;
}

export interface ResolveOptions {
  /** Request field name reported in validation errors. */
  field?: string;
  /** Abort signal from the inbound request. */
  signal?: AbortSignal;
  /**
   * Shared request budget (see `createMediaBudget`). The count slot is claimed
   * synchronously before the first `await`; the byte side is checked once the
   * payload size is known.
   *
   * A source the budget cannot fit never yields a partial attachment: it
   * rejects with `AttachmentOmittedError` instead of returning truncated bytes.
   * Prefer `resolveAttachments` when resolving more than one source: it reports
   * the same situation as an `omitted` entry and admits in declaration order,
   * which a bare loop of concurrent calls cannot guarantee.
   */
  budget?: MediaBudget;
}

/** Why a source was never fetched. */
export type OmissionReason = "count" | "bytes";

/** Hard ceiling for one request's media. */
export interface MediaBudgetLimits {
  /** Maximum number of attachments the request may resolve. */
  readonly maxCount: number;
  /** Maximum combined decoded bytes the request may retain. */
  readonly maxBytes: number;
}

/**
 * Request-level media budget.
 *
 * The count slot is claimed synchronously, before the first `await` of an
 * attachment, so concurrent resolutions can never both take the last slot. The
 * byte side is an admission ledger: bytes are booked only once the payload size
 * is known, and a payload that does not fit is refused *whole* (nothing is
 * booked and its buffer is dropped). Booking a fixed per-entry ceiling up front
 * instead would let the first concurrent download reserve the entire budget and
 * starve every sibling of a request that fits comfortably.
 *
 * The per-item read is bounded by `min(config.maxAttachmentBytes, maxBytes)`, so
 * a single attachment may still use the whole request budget, while
 * `usedBytes <= maxBytes` holds at all times.
 */
export interface MediaBudget extends MediaBudgetLimits {
  /** Count slots claimed; released again by `releaseSlot`. */
  readonly usedCount: number;
  /** Bytes admitted, i.e. actually retained. */
  readonly usedBytes: number;
  /** Claim one of the `maxCount` slots; `false` when they are all taken. */
  claimSlot(): boolean;
  /** Give a claimed slot back after a failed resolution. */
  releaseSlot(): void;
  /** Book `bytes` when they still fit; `false` books nothing. */
  admit(bytes: number): boolean;
}

/**
 * Clamp a limit to a non-negative integer.
 *
 * `Math.max(0, Math.trunc(NaN))` is `NaN`, and every comparison against `NaN`
 * is false: a `NaN` limit used to switch the budget off entirely.
 */
function finiteLimit(value: number): number {
  const truncated = Math.trunc(value);
  return Number.isFinite(truncated) ? Math.max(0, truncated) : 0;
}

/** The only budget implementation; `createMediaBudget` is the public factory. */
class RequestMediaBudget implements MediaBudget {
  readonly maxCount: number;
  readonly maxBytes: number;
  #usedCount = 0;
  #usedBytes = 0;

  constructor(limits: MediaBudgetLimits) {
    this.maxCount = finiteLimit(limits.maxCount);
    this.maxBytes = finiteLimit(limits.maxBytes);
  }

  get usedCount(): number {
    return this.#usedCount;
  }

  get usedBytes(): number {
    return this.#usedBytes;
  }

  claimSlot(): boolean {
    if (this.#usedCount >= this.maxCount) return false;
    this.#usedCount += 1;
    return true;
  }

  releaseSlot(): void {
    this.#usedCount = Math.max(0, this.#usedCount - 1);
  }

  admit(bytes: number): boolean {
    // `Math.max(0, Math.trunc(NaN))` is `NaN`, every comparison against it is
    // false, and `#usedBytes` then stays `NaN` — which admits every later
    // attachment. The constructor already refuses a `NaN` *limit* for exactly this
    // reason; the argument needs the same guard.
    if (!Number.isFinite(bytes)) return false;
    const size = Math.max(0, Math.trunc(bytes));
    if (this.#usedBytes + size > this.maxBytes) return false;
    this.#usedBytes += size;
    return true;
  }
}

/** Create the per-request budget shared by every attachment of one request. */
export function createMediaBudget(limits: MediaBudgetLimits): MediaBudget {
  return new RequestMediaBudget(limits);
}

/**
 * Marker rejection for a source the request budget cannot fit.
 *
 * It is an `ApiError` (400 `attachment_omitted`) so it can never turn into a
 * 500 if it escapes. Only direct callers of `resolveAttachment` see it; a batch
 * that goes through `resolveAttachments` gets the same situation reported as an
 * `omitted` entry instead.
 */
export class AttachmentOmittedError extends ApiError {
  readonly reason: OmissionReason;

  constructor(reason: OmissionReason, field: string, budget: MediaBudgetLimits) {
    super(
      400,
      "invalid_request_error",
      reason === "count"
        ? `Attachment was not fetched: the request already claimed its ${budget.maxCount}-attachment limit.`
        : `Attachment was not fetched: the request already filled its ${budget.maxBytes}-byte combined attachment budget.`,
      { code: "attachment_omitted", param: field },
    );
    this.name = "AttachmentOmittedError";
    this.reason = reason;
  }
}

/** One source the budget refused, reported so the caller can tell the model. */
export interface OmittedAttachment {
  /** Declaration index in the source list. */
  readonly index: number;
  /** Name hint, when the source carried one. */
  readonly name?: string;
  readonly reason: OmissionReason;
}

export interface ResolveAttachmentsOptions extends ResolveOptions {
  /** In-flight downloads; clamped to 1..8. Default 4. */
  concurrency?: number;
  /** Called for every omitted source (logging / metrics hook). */
  onOmit?: (omission: OmittedAttachment) => void;
}

export interface ResolveAttachmentsResult {
  /** Resolved attachments, in declaration order. */
  readonly attachments: Attachment[];
  /** Sources that were never fetched because the budget was spent. */
  readonly omitted: OmittedAttachment[];
}

/** Default worker-pool size for one request's attachments. */
const DEFAULT_MEDIA_CONCURRENCY = 4;
/** Hard ceiling for the pool, whatever a caller asks for. */
const MAX_MEDIA_CONCURRENCY = 8;

// A URI scheme is case-insensitive (RFC 3986 §3.1): `DATA:` is the same scheme as
// `data:`, so a legal uppercase inline payload used to be rejected as malformed.
const DATA_URI_PATTERN = /^data:([^,]*?),(.*)$/is;

/**
 * The `;base64` data-URI parameter.
 *
 * The lookahead requires the parameter to end its header segment: `/;base64/i`
 * alone matched a *different* parameter that merely starts with the flag
 * (`;base64foo=1`), so a plain-text URI took the base64 branch and its literal
 * text was decoded into garbage bytes (P-09).
 */
const DATA_URI_BASE64_FLAG = /;base64(?=;|$)/i;

/**
 * `O_NOFOLLOW` where the platform has it.
 *
 * Windows exposes no equivalent flag, so the final-component guarantee is
 * POSIX-only and the value there is `0` (a plain `O_RDONLY` open).
 */
const OPEN_NOFOLLOW: number = process.platform === "win32" ? 0 : fsConstants.O_NOFOLLOW;

/** Resolve any supported media source into an attachment. */
export async function resolveAttachment(
  source: MediaSource,
  config: Config,
  options: ResolveOptions = {},
): Promise<Attachment> {
  const field = options.field ?? "attachment";
  const budget = options.budget;
  // An already-disconnected caller must not spend disk/CPU on a local file, a
  // base64 payload or a data URI: only the network path used to observe the
  // signal, so up to `maxAttachments × maxAttachmentBytes` was still read.
  throwIfAborted(options.signal, field);
  // The count slot is claimed synchronously, before the first `await`, so two
  // concurrent resolutions can never both take the last slot. Byte admission
  // happens once the payload size is known: booking a per-entry ceiling up front
  // would let the first download reserve the whole budget and starve its
  // siblings.
  let limitBytes = config.maxAttachmentBytes;
  if (budget !== undefined) {
    if (!budget.claimSlot()) throw new AttachmentOmittedError("count", field, budget);
    limitBytes = Math.min(config.maxAttachmentBytes, budget.maxBytes);
  }

  try {
    const attachment = await resolveSource(source, config, field, limitBytes, options.signal);
    if (budget !== undefined && !budget.admit(retainedBytes(attachment))) {
      throw new AttachmentOmittedError("bytes", field, budget);
    }
    return attachment;
  } catch (error) {
    // The slot is given back so a later source can still be tried; no bytes
    // were admitted for this attachment.
    if (budget !== undefined) budget.releaseSlot();
    throw error;
  }
}

/**
 * Resolve many sources under one request budget and one abort controller.
 *
 * - At most `budget.maxCount` entries are fetched. A source is skipped without a
 *   fetch once no count slot is free or the byte budget is already spent, and it
 *   is reported in `omitted` — so its own validation errors no longer surface.
 * - Admission is decided when a download *settles*, not when the ordered ledger
 *   reaches its index, so the accepted set can depend on which download finishes
 *   first once the combined budget is exceeded. Deferring the charge let every
 *   remaining source download in full behind one stalled head (measured 16x the
 *   byte budget in traffic and 4.4x in retained memory). What is deterministic is
 *   the *reporting* order: the pool hands out indexes monotonically and the
 *   ledger emits accepted attachments and omissions in declaration order.
 *   `usedBytes <= budget.maxBytes` holds after every decision and a payload that
 *   does not fit is dropped whole rather than truncated.
 * - Downloads run through a small worker pool (`concurrency`, default 4, hard
 *   ceiling 8) instead of one unbounded `Promise.all` per message.
 * - The first hard failure aborts the request-level controller, so siblings stop
 *   immediately rather than running to `mediaFetchTimeoutMs`, and that error is
 *   rethrown once the pool settles.
 * - The caller signal is chained to that controller, so a disconnect cancels
 *   every in-flight download.
 *
 * With no explicit budget the ceiling is `config.maxAttachments` entries and
 * `config.maxAttachmentBytes` combined bytes — the same limits the prompt
 * builder applies later, but enforced before anything is fetched.
 */
export async function resolveAttachments(
  sources: readonly MediaSource[],
  config: Config,
  options: ResolveAttachmentsOptions = {},
): Promise<ResolveAttachmentsResult> {
  const field = options.field ?? "attachment";
  // The batch path used to abort only its own download controller, so an
  // already-disconnected caller still had every inline (base64 / data URI)
  // payload decoded and charged to the request budget — the opposite of the
  // guarantee `resolveAttachment()` gives the same caller.
  throwIfAborted(options.signal, field);
  const budget =
    options.budget ?? createMediaBudget({ maxCount: config.maxAttachments, maxBytes: config.maxAttachmentBytes });
  // One attachment may still use the whole request budget: shrinking this read
  // bound to what is *left* turned a payload the budget cannot fit into a hard
  // `attachment_too_large` failure instead of an omission, so the aggregate is
  // enforced by admission (charged as each download settles) instead.
  const limitBytes = Math.min(config.maxAttachmentBytes, budget.maxBytes);

  const controller = new AbortController();
  const callerSignal = options.signal;
  const onAbort = (): void => controller.abort(callerSignal?.reason);
  if (callerSignal?.aborted) controller.abort(callerSignal.reason);
  else callerSignal?.addEventListener("abort", onAbort, { once: true });

  type Decision =
    | { readonly kind: "resolved"; readonly attachment: Attachment }
    | { readonly kind: "omitted"; readonly reason: OmissionReason };

  const decisions = new Map<number, Decision>();
  const attachments: Attachment[] = [];
  const omitted: OmittedAttachment[] = [];
  let cursor = 0;
  let nextAdmit = 0;
  let failure: unknown;
  // Kept apart from `failure`: an instrumentation sink throwing is not a
  // download failure, and conflating the two let the sink's own error escape
  // `Promise.all` (so the documented `ApiError` rethrow was skipped) while
  // sibling workers that had already passed the `failure` check kept running.
  let sinkFailure: unknown;
  /**
   * Workers with a claimed slot currently resolving a source. A count-blocked
   * worker waits for this to change instead of dropping its source before a
   * sibling that may fail byte admission has released its slot.
   */
  let inFlight = 0;
  const slotWaiters: Array<() => void> = [];
  const wakeSlotWaiters = (): void => {
    const waiters = slotWaiters.splice(0, slotWaiters.length);
    for (const wake of waiters) wake();
  };
  const waitForSlotChange = (): Promise<void> =>
    new Promise<void>((resolve) => {
      slotWaiters.push(resolve);
    });

  const recordOmission = (index: number, reason: OmissionReason): void => {
    const name = sources[index]?.name;
    const omission: OmittedAttachment = { index, reason, ...(name !== undefined ? { name } : {}) };
    omitted.push(omission);
    if (sinkFailure !== undefined) return;
    try {
      options.onOmit?.(omission);
    } catch (error) {
      // `onOmit` is documented public API and is invoked from inside the worker's
      // `try` block, so an unguarded throw is classified as a download failure and
      // escapes through `Promise.all` unwrapped. Treat it as the same bounded
      // batch failure instead: record it, stop pulling work and abort siblings
      // through the shared controller so every worker exits before the pool
      // settles.
      sinkFailure = error;
      controller.abort(error);
    }
  };

  /** Admit every contiguous decision, oldest index first. */
  const drain = (): void => {
    for (;;) {
      const decision = decisions.get(nextAdmit);
      if (decision === undefined) return;
      decisions.delete(nextAdmit);

      if (decision.kind === "omitted") {
        // The ledger advances *before* the caller-supplied sink runs. `onOmit` is
        // documented API and may throw, and it is invoked from inside the worker's
        // try block; leaving `nextAdmit` pointing at this index while the decision
        // was already deleted made the next `drain()` re-report the same omission
        // and stop admitting every later index — a throwing instrumentation sink
        // corrupted the batch it was only meant to observe.
        const index = nextAdmit;
        nextAdmit += 1;
        recordOmission(index, decision.reason);
        continue;
      }
      // Already charged by the worker that resolved it; `drain()` walks indexes
      // in order, so this array stays ordered.
      attachments.push(decision.attachment);
      nextAdmit += 1;
    }
  };

  const worker = async (): Promise<void> => {
    for (;;) {
      if (failure !== undefined || sinkFailure !== undefined) return;
      const index = cursor;
      cursor += 1;
      if (index >= sources.length) return;
      const source = sources[index];
      if (source === undefined) {
        // A hole in the list is a caller bug, not user input: fail like an
        // empty source would, and keep the admission ledger contiguous.
        failure = ApiError.badRequest("Attachment has no source: provide dataUri, base64, url or path.", {
          code: "invalid_attachment",
          param: field,
        });
        controller.abort(failure);
        return;
      }

      for (;;) {
        if (failure !== undefined || sinkFailure !== undefined) return;
        // Never dial a source that cannot be admitted. If another worker still
        // holds a count slot, wait: it may fail byte admission and release the
        // slot, in which case this source deserves to be reconsidered.
        if (!budget.claimSlot()) {
          if (inFlight === 0) {
            decisions.set(index, { kind: "omitted", reason: "count" });
            drain();
            break;
          }
          await waitForSlotChange();
          continue;
        }
        if (budget.usedBytes >= budget.maxBytes) {
          budget.releaseSlot();
          decisions.set(index, { kind: "omitted", reason: "bytes" });
          drain();
          wakeSlotWaiters();
          break;
        }

        inFlight += 1;
        try {
          // An inline source is resolved synchronously and never observes the
          // request-level controller, so an abort that lands between two sources
          // must be checked before this decode as well as up front.
          throwIfAborted(controller.signal, field);
          const attachment = await resolveSource(source, config, field, limitBytes, controller.signal);
          // Admitted as soon as the download settles, not when the ordered ledger
          // reaches this index: while the head of the list is stalled, deferring the
          // charge let every remaining source download in full (measured 16x the
          // byte budget of network traffic and 4.4x in retained memory) before all
          // but one were dropped. The accepted set can therefore depend on which
          // download finishes first, which is the trade-off for bounding the
          // aggregate to one budget.
          if (!budget.admit(retainedBytes(attachment))) {
            budget.releaseSlot();
            decisions.set(index, { kind: "omitted", reason: "bytes" });
          } else {
            decisions.set(index, { kind: "resolved", attachment });
          }
          drain();
        } catch (error) {
          budget.releaseSlot();
          // The first hard failure wins: stop pulling work and abort the siblings.
          if (failure === undefined) {
            failure = error;
            controller.abort(error);
          }
          inFlight -= 1;
          wakeSlotWaiters();
          return;
        }
        inFlight -= 1;
        wakeSlotWaiters();
        break;
      }
    }
  };

  const requested = options.concurrency ?? DEFAULT_MEDIA_CONCURRENCY;
  const truncated = Math.trunc(requested);
  // `Math.trunc(NaN)` is `NaN`, and `Math.max(1, NaN)` is `NaN` too: the pool
  // then built zero workers and every source was silently dropped with no
  // omission note.
  const bounded = Number.isFinite(truncated)
    ? Math.max(1, Math.min(MAX_MEDIA_CONCURRENCY, truncated))
    : DEFAULT_MEDIA_CONCURRENCY;
  const poolSize = Math.min(bounded, Math.max(1, sources.length));

  try {
    await Promise.all(Array.from({ length: poolSize }, () => worker()));
  } catch (error) {
    // `drain()` runs in two places, and both the ledger walk and the worker's
    // own `try` can surface a throwing sink. `recordOmission()` already recorded
    // it, so dropping it here is what lets the pool settle before the rethrows
    // below — the documented "first hard failure is rethrown as an `ApiError`"
    // contract stays intact instead of leaking the sink's raw error.
    if (failure === undefined && sinkFailure === undefined) throw error;
  } finally {
    callerSignal?.removeEventListener("abort", onAbort);
  }

  // The instrumentation failure is rethrown first: it is the caller's own error,
  // and a sibling that failed while unwinding (because the controller aborted it)
  // must not mask it.
  if (sinkFailure !== undefined) throw sinkFailure;
  if (failure !== undefined) throw failure;

  drain();
  omitted.sort((left, right) => left.index - right.index);
  return { attachments, omitted };
}

/**
 * Render omissions as the prompt note the model reads, mirroring the wording
 * the prompt builder uses for attachments it drops later. Empty when nothing
 * was omitted, so a caller can append it unconditionally.
 *
 * Pass the limits the request budget was built from — `MediaBudgetLimits`, so
 * an adapter can hand over its budget (or `{ maxCount: config.maxAttachments,
 * maxBytes: config.maxAttachmentBytes }`) and the quoted numbers always match
 * the enforced ones.
 */
export function formatOmissionNote(omitted: readonly OmittedAttachment[], limits: MediaBudgetLimits): string {
  if (omitted.length === 0) return "";

  const overByteBudget = omitted.some((entry) => entry.reason === "bytes");
  const labels = omitted.map((entry) => {
    const label = entry.name ?? `attachment #${entry.index + 1}`;
    return entry.reason === "count" ? `${label} (over the ${limits.maxCount}-file limit)` : label;
  });
  const suffix = overByteBudget
    ? ` - the request exceeded the ${limits.maxBytes}-byte combined attachment budget`
    : "";
  return `[attachments omitted: ${labels.join(", ")}${suffix}]`;
}

/** Validate the source shape and dispatch to the matching resolver. */
async function resolveSource(
  source: MediaSource,
  config: Config,
  field: string,
  limitBytes: number,
  signal: AbortSignal | undefined,
): Promise<Attachment> {
  const provided = [source.dataUri, source.base64, source.url, source.path].filter(
    (value): value is string => typeof value === "string" && value.length > 0,
  );

  if (provided.length === 0) {
    throw ApiError.badRequest("Attachment has no source: provide dataUri, base64, url or path.", {
      code: "invalid_attachment",
      param: field,
    });
  }
  if (provided.length > 1) {
    throw ApiError.badRequest("Attachment must use exactly one source (dataUri, base64, url or path).", {
      code: "invalid_attachment",
      param: field,
    });
  }

  if (source.dataUri) return resolveDataUri(source, config, field, limitBytes);
  // An empty `file_data` (a blank form field a client serialises anyway) must not
  // shadow a `file_url` sent beside it: the source list above already dropped the
  // empty string, so the base64 branch is taken only for a payload that has bytes.
  if (source.base64 !== undefined && source.base64.length > 0) {
    return resolveBase64(source, config, field, limitBytes);
  }
  if (source.url) return resolveUrl(source, config, field, limitBytes, signal);
  return resolveLocalFile(source, config, field, limitBytes, signal);
}

/** Build a `data:` URI from an attachment payload. */
export function buildDataUri(attachment: Pick<Attachment, "data" | "mime">): string {
  return `data:${attachment.mime};base64,${attachment.data}`;
}

function resolveDataUri(source: MediaSource, config: Config, field: string, limitBytes: number): Attachment {
  const match = DATA_URI_PATTERN.exec(source.dataUri ?? "");
  if (!match) {
    throw ApiError.badRequest("Malformed data URI in attachment.", { code: "invalid_attachment", param: field });
  }
  const meta = match[1] ?? "";
  const payload = match[2] ?? "";
  const isBase64 = DATA_URI_BASE64_FLAG.test(meta);
  const declaredMime = normaliseMimeType(meta.split(";")[0] ?? "");

  let buffer: Buffer;
  if (isBase64) {
    // Only the part after the comma is a base64 payload; the `data:` prefix is
    // never counted against the encoded-length bound. The line breaks of a
    // MIME-wrapped payload carry no bytes, so they are stripped before the bound
    // and the decode: the cap then measures the characters that actually decode.
    const encoded = stripBase64Whitespace(payload);
    assertEncodedWithinLimit(encoded, field, limitBytes);
    buffer = decodeBase64(encoded, field);
  } else {
    buffer = decodeTextDataUriPayload(payload, field, limitBytes);
  }

  assertWithinBudget(buffer.byteLength, config, field, source.name, limitBytes);

  const mime = sniffOrDeclare(buffer, declaredMime ?? source.mime, source.name);
  return toAttachment(buffer, mime, source.name, field, "data-uri");
}

function resolveBase64(source: MediaSource, config: Config, field: string, limitBytes: number): Attachment {
  // The whitespace of a MIME-wrapped payload is stripped before the encoded-length
  // bound and the decode: a payload wrapped at 76 characters per line decodes to
  // the same bytes but is ~2.6 % longer as it arrives, which used to push a
  // payload within ~1.4 % of the cap over the bound.
  const payload = stripBase64Whitespace(source.base64 ?? "");
  // Refuse an obviously oversized payload on its encoded length, before the
  // decoded copy is allocated.
  assertEncodedWithinLimit(payload, field, limitBytes);
  const buffer = decodeBase64(payload, field);
  assertWithinBudget(buffer.byteLength, config, field, source.name, limitBytes);
  const mime = sniffOrDeclare(buffer, source.mime, source.name);
  return toAttachment(buffer, mime, source.name, field, "base64");
}

async function resolveUrl(
  source: MediaSource,
  config: Config,
  field: string,
  limitBytes: number,
  signal: AbortSignal | undefined,
): Promise<Attachment> {
  if (!config.allowRemoteMediaUrls) {
    throw ApiError.badRequest(
      "Remote media URLs are disabled on this server (OPENCODE_ALLOW_REMOTE_MEDIA_URLS=false).",
      { code: "remote_media_disabled", param: field },
    );
  }

  let current = parseHttpUrl(source.url, field);

  const controller = new AbortController();
  // `config` clamps this to Node's timer limit, but the resolver is also called
  // with hand-built configurations: anything above `2^31-1` would be coerced to a
  // **1 ms** delay by `setTimeout`, aborting every download immediately.
  const fetchTimeoutMs = Math.min(config.mediaFetchTimeoutMs, 2 ** 31 - 1);
  const deadline = Date.now() + fetchTimeoutMs;
  const timer = setTimeout(() => controller.abort(new MediaFetchTimeoutError(fetchTimeoutMs)), fetchTimeoutMs);
  const onAbort = (): void => controller.abort(signal?.reason);
  // `AbortSignal.abort()` is already aborted, and an already-aborted signal never
  // fires its listeners: without this branch an aborted caller still downloaded
  // every remaining attachment.
  if (signal?.aborted) controller.abort(signal.reason);
  else signal?.addEventListener("abort", onAbort, { once: true });

  /**
   * The response body of the hop being handled, destroyed by `finally` unless a
   * branch already consumed it.
   *
   * A redirect whose next hop fails re-validation used to `throw` between the
   * `Location` parse and the `destroy()` call, leaving a live `IncomingMessage`
   * and its keep-alive socket behind for the agent idle timeout. One per
   * attachment, attacker-paced. Every other exit destroyed it; this makes the
   * cleanup structural instead of one `destroy()` per branch.
   */
  let hopBody: http.IncomingMessage | undefined;
  const releaseHopBody = (): void => {
    if (hopBody === undefined) return;
    if (!hopBody.destroyed) hopBody.destroy();
    hopBody = undefined;
  };

  try {
    // Redirects are followed manually so every hop is re-validated: letting the
    // HTTP client follow them would let an allowed public URL bounce the request
    // to loopback or a cloud metadata endpoint.
    for (let hop = 0; hop <= MAX_REDIRECTS; hop += 1) {
      // DNS resolution counts against the fetch budget: `dns.lookup()` is
      // `getaddrinfo`-based, takes no timeout and cannot be cancelled, so a
      // stalled resolver would otherwise hold the request (and a pool worker)
      // for the OS resolver budget, per hop, with the client-disconnect signal
      // unable to interrupt it (SEC-04).
      const pinned = await resolvePinnedAddress(current, config, field, {
        signal: controller.signal,
        timeoutMs: Math.max(0, deadline - Date.now()),
      });
      if (controller.signal.aborted) throw controller.signal.reason ?? new Error("media fetch aborted");
      const response = await requestMedia(current, controller.signal, pinned);
      hopBody = response.body;

      const location = headerValue(response.headers["location"]);
      if (!isRedirect(response.status) || !location) {
        if (response.status < 200 || response.status >= 300) {
          logMediaDebug(
            config,
            { field, url: describeUrl(current), status: response.status },
            "attachment download failed with an HTTP error status",
          );
          throw ApiError.badRequest(`Attachment download failed with HTTP ${response.status}.`, {
            code: "attachment_download_failed",
            param: field,
          });
        }

        const declaredLength = Number(headerValue(response.headers["content-length"]) ?? "0");
        if (Number.isFinite(declaredLength) && declaredLength > limitBytes) {
          throw ApiError.badRequest(
            `Attachment is larger than the ${limitBytes}-byte limit (content-length: ${declaredLength}).`,
            { code: "attachment_too_large", param: field },
          );
        }

        // `readBounded()` caps the bytes **as received**, so a compressed body
        // would bypass the decoded-size budget and be inlined as media of the
        // declared type. `node:http` does not decompress, and the request asks
        // for `identity`, so any other encoding is a protocol mismatch.
        const encoding = normalise(headerValue(response.headers["content-encoding"]) ?? "");
        if (encoding !== "" && encoding !== "identity") {
          throw ApiError.badRequest(
            `Attachment download used an unsupported content-encoding: ${encoding}.`,
            { code: "attachment_download_failed", param: field },
          );
        }

        // The stream is consumed by `readBounded()`; the `finally` below finds
        // the body already destroyed and does nothing.
        const buffer = await readBounded(
          response.body,
          limitBytes,
          field,
          Number.isFinite(declaredLength) && declaredLength >= 0 ? declaredLength : undefined,
        );
        hopBody = undefined;
        const headerMime = normaliseMimeType(headerValue(response.headers["content-type"]) ?? "");
        const name = source.name ?? deriveName(current, headerMime);
        const mime = sniffOrDeclare(buffer, headerMime ?? source.mime, name);
        // `origin` follows the same policy as `describeUrl()`: host plus
        // pathname only. `URL.toString()` would keep a `user:password@` userinfo
        // component (which the request never sends, so recording it would leak a
        // secret the download never used) and the query string (a signed URL's
        // credential), and the attachment travels on into prompts and logs.
        return toAttachment(buffer, mime, name, field, describeUrl(current));
      }

      if (hop === MAX_REDIRECTS) {
        logMediaDebug(
          config,
          { field, url: describeUrl(current), hops: MAX_REDIRECTS },
          "attachment URL exceeded the redirect limit",
        );
        throw ApiError.badRequest(`Attachment URL exceeded ${MAX_REDIRECTS} redirects.`, {
          code: "attachment_download_failed",
          param: field,
        });
      }

      let next: URL;
      try {
        next = new URL(location, current);
      } catch {
        logMediaDebug(
          config,
          // The raw header used to be logged: a `Location` may carry a
          // `user:password@` component or a signed query string, which is exactly
          // what `describeUrl()` exists to keep out of the log.
          { field, url: describeUrl(current), location: describeLocationHeader(location) },
          "attachment redirect returned an invalid location",
        );
        throw ApiError.badRequest("Attachment redirect returned an invalid location.", {
          code: "attachment_download_failed",
          param: field,
        });
      }

      // The body is released *before* the next-hop validation, so a redirect to
      // a scheme outside the allow-list cannot leak the connection even if the
      // validation grows another throw.
      releaseHopBody();
      // Scheme allow-list before the next hop; the address guard runs per hop.
      try {
        parseHttpUrl(next.toString(), field);
      } catch (error) {
        logMediaDebug(
          config,
          { field, url: describeUrl(current), next: describeUrl(next), protocol: next.protocol },
          "attachment redirect rejected by the scheme allow-list",
        );
        throw error;
      }
      // A TLS-protected fetch must not be downgraded by a redirect: a network
      // attacker could substitute the media after the guard ran.
      if (current.protocol === "https:" && next.protocol === "http:") {
        logMediaDebug(
          config,
          { field, url: describeUrl(current), next: describeUrl(next) },
          "attachment redirect downgraded https to http",
        );
        throw ApiError.badRequest("Attachment redirect downgraded HTTPS to HTTP.", {
          code: "attachment_download_failed",
          param: field,
        });
      }
      current = next;
    }

    throw ApiError.badRequest(`Attachment URL exceeded ${MAX_REDIRECTS} redirects.`, {
      code: "attachment_download_failed",
      param: field,
    });
  } catch (error) {
    if (error instanceof ApiError) throw error;
    // Transport detail (errno, TLS error, a non-HTTP port's parse error) is a
    // connect oracle for an authenticated caller, and `error.message` for a
    // non-HTTP port quotes the remote protocol. Keep it server-side only.
    logMediaDebug(
      config,
      {
        field,
        url: describeUrl(current),
        reason: transportErrorReason(error),
        aborted: controller.signal.aborted,
      },
      "attachment download failed",
    );
    throw ApiError.badRequest("Attachment download failed.", { code: "attachment_download_failed", param: field });
  } finally {
    releaseHopBody();
    clearTimeout(timer);
    signal?.removeEventListener("abort", onAbort);
  }
}

/** Addresses that passed the private-network guard and will be dialled directly. */
interface PinnedAddress {
  /**
   * Every validated address, in resolver order.
   *
   * The whole list is pinned rather than its first entry: Node's happy-eyeballs
   * fallback (`autoSelectFamily`) needs the other candidates to fail over to a
   * working address family, and returning one entry disabled it.
   */
  readonly addresses: readonly LookupAddress[];
}

/** First value of an HTTP header that Node may expose as an array. */
function headerValue(value: string | string[] | undefined): string | undefined {
  if (Array.isArray(value)) return value[0];
  return value;
}

/**
 * Raised when name resolution blows the remaining fetch budget.
 *
 * A sentinel rather than a bare `AbortError` so the transport-error log can say
 * "dns timeout" instead of an opaque abort, while the caller still receives the
 * standard 400.
 */
class MediaFetchTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`media fetch timed out after ${timeoutMs} ms`);
    this.name = "MediaFetchTimeoutError";
  }
}

/**
 * Resolve the host of a URL and return the address the connection must use.
 *
 * With `OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=true` the guard is off and `undefined`
 * is returned: the public path keeps the default connect-time resolution. With
 * the guard on, the address is pinned and handed to the request through a
 * `lookup` callback, so the socket connects to exactly the address that was
 * validated instead of resolving the hostname a second time (DNS rebinding).
 *
 * The lookup is bounded by the caller's `signal` and the remaining fetch budget
 * (SEC-04): `dns.lookup()` itself can be neither timed out nor cancelled, so the
 * race in `lookupAddressesWithin()` is what keeps a stalled resolver from holding
 * the request for the OS resolver budget on every hop.
 */
async function resolvePinnedAddress(
  url: URL,
  config: Config,
  field: string,
  budget: { signal: AbortSignal; timeoutMs: number },
): Promise<PinnedAddress | undefined> {
  if (config.allowPrivateMediaUrls) return undefined;

  const hostname = url.hostname.replace(/^\[|\]$/g, "");
  if (isPrivateHost(hostname)) {
    throw ApiError.badRequest(
      `Refusing to fetch a private network address (${hostname}); set OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=true to allow it.`,
      { code: "private_media_blocked", param: field },
    );
  }

  const literal = net.isIP(hostname);
  if (literal !== 0) return { addresses: [{ address: hostname, family: literal }] };

  // One lookup, validated, then pinned for the connect. The second lookup this
  // used to perform resolved the same hostname again and threw the first answer
  // away, which doubled resolver latency per redirect hop (up to six) and doubled
  // the exposure to a stalled `getaddrinfo` that cannot be cancelled.
  const validated = await lookupAddressesWithin(hostname, budget);
  assertAddressesPublic(validated, hostname, field);
  if (validated.length === 0) {
    throw ApiError.badRequest(`Attachment host ${hostname} resolved to no addresses.`, {
      code: "attachment_download_failed",
      param: field,
    });
  }
  return { addresses: validated };
}

/**
 * Look a hostname up under the caller's abort signal and the remaining fetch
 * budget.
 *
 * `dns.lookup()` accepts neither a timeout nor an abort, so it is raced against
 * both here. The underlying `getaddrinfo` call keeps running after the race is
 * lost — Node exposes no way to cancel it — but the request stops waiting and the
 * caller gets the standard 400 instead of being held for the OS resolver budget.
 */
async function lookupAddressesWithin(
  hostname: string,
  budget: { signal: AbortSignal; timeoutMs: number },
): Promise<LookupAddress[]> {
  const { signal, timeoutMs } = budget;
  if (signal.aborted) throw signal.reason ?? new Error("media fetch aborted");
  if (timeoutMs <= 0) throw new MediaFetchTimeoutError(timeoutMs);

  let timer: NodeJS.Timeout | undefined;
  const deadline = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new MediaFetchTimeoutError(timeoutMs)), timeoutMs);
  });
  let onAbort: (() => void) | undefined;
  const aborted = new Promise<never>((_resolve, reject) => {
    onAbort = (): void => {
      signal.removeEventListener("abort", onAbort as () => void);
      reject(signal.reason ?? new MediaFetchTimeoutError(timeoutMs));
    };
    if (signal.aborted) onAbort();
    else signal.addEventListener("abort", onAbort, { once: true });
  });

  try {
    // The attempt only starts once it owns a global resolver slot; a queued
    // attempt is cancelled by its request signal instead of running after the
    // request it belongs to has been answered.
    const lookup = withLookupSlot(signal, () => lookupAddresses(hostname));
    // A rejection of the losing promise must not surface as an unhandled
    // rejection once the race has settled.
    lookup.catch(() => undefined);
    aborted.catch(() => undefined);
    return await Promise.race([lookup, deadline, aborted]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
    if (onAbort !== undefined) signal.removeEventListener("abort", onAbort);
  }
}

/**
 * Process-wide ceiling on in-flight `getaddrinfo` calls.
 *
 * `dns.lookup()` runs on the shared libuv threadpool (four threads by default),
 * which also serves every `open`, `readlink` and `stat` this module performs, and
 * a per-request pool does not bound the process: N concurrent requests each
 * looked up their sources in parallel, and the lookups kept running after the
 * request that started them was already answered. The queue makes the resolver
 * work a bounded resource; a queued lookup can be cancelled by its request
 * signal before it ever starts.
 */
const MAX_INFLIGHT_LOOKUPS = 8;

/** Lookups currently executing a `getaddrinfo` call. */
let inflightLookups = 0;
/** Resolvers waiting for a free lookup slot, oldest first. */
const lookupWaiters: Array<() => void> = [];

/** Run `task` once a global lookup slot is free, or reject when `signal` aborts. */
async function withLookupSlot<T>(signal: AbortSignal, task: () => Promise<T>): Promise<T> {
  if (signal.aborted) throw signal.reason ?? new Error("media fetch aborted");
  while (inflightLookups >= MAX_INFLIGHT_LOOKUPS) {
    await new Promise<void>((resolve, reject) => {
      const onAbort = (): void => {
        const index = lookupWaiters.indexOf(admit);
        if (index >= 0) lookupWaiters.splice(index, 1);
        reject(signal.reason ?? new Error("media fetch aborted"));
      };
      const admit = (): void => {
        signal.removeEventListener("abort", onAbort);
        resolve();
      };
      signal.addEventListener("abort", onAbort, { once: true });
      lookupWaiters.push(admit);
    });
  }
  inflightLookups += 1;
  try {
    return await task();
  } finally {
    inflightLookups -= 1;
    lookupWaiters.shift()?.();
  }
}

async function lookupAddresses(hostname: string): Promise<LookupAddress[]> {
  return dns.lookup(hostname, { all: true, verbatim: true });
}

/** Throw a disconnected caller's abort as the documented media failure. */
function throwIfAborted(signal: AbortSignal | undefined, field = "attachment"): void {
  if (signal?.aborted === true) {
    throw ApiError.badRequest("Client closed the request before the attachment was resolved.", {
      code: "attachment_download_failed",
      param: field,
    });
  }
}

function assertAddressesPublic(addresses: readonly LookupAddress[], hostname: string, field: string): void {
  for (const entry of addresses) {
    if (isPrivateHost(entry.address)) {
      throw ApiError.badRequest(
        `Refusing to fetch ${hostname}: it resolves to a private address (${entry.address}).`,
        { code: "private_media_blocked", param: field },
      );
    }
  }
}

/** A `net` lookup callback that always returns the validated addresses. */
function pinnedLookup(pinned: PinnedAddress): net.LookupFunction {
  const addresses = pinned.addresses;
  return (_hostname, options, callback) => {
    if (options.all === true) {
      callback(null, [...addresses]);
      return;
    }
    const first = addresses[0] as LookupAddress;
    callback(null, first.address, first.family);
  };
}

interface MediaResponse {
  readonly status: number;
  readonly headers: http.IncomingHttpHeaders;
  readonly body: http.IncomingMessage;
}

/**
 * Issue one GET for a remote attachment.
 *
 * `node:http`/`node:https` are used directly instead of `fetch` because they
 * accept a `lookup` callback: that is what pins the connection to the validated
 * address. Host and (for HTTPS) SNI keep the original hostname.
 */
function requestMedia(url: URL, signal: AbortSignal, pinned: PinnedAddress | undefined): Promise<MediaResponse> {
  return new Promise((resolve, reject) => {
    const isHttps = url.protocol === "https:";
    const hostname = url.hostname.replace(/^\[|\]$/g, "");
    const options: https.RequestOptions = {
      protocol: url.protocol,
      hostname,
      port: url.port !== "" ? Number(url.port) : isHttps ? 443 : 80,
      path: `${url.pathname}${url.search}`,
      method: "GET",
      headers: {
        accept: "*/*",
        // `node:http` does not decompress bodies the way `fetch` did, so ask for
        // the bytes as they are stored.
        "accept-encoding": "identity",
        "user-agent": "opencode-api/0.1",
        // Preserve the caller-visible authority even when the socket is pinned.
        host: url.host,
      },
      signal,
      ...(pinned ? { lookup: pinnedLookup(pinned) } : {}),
    };
    // TLS SNI must stay the hostname, not the pinned address.
    if (isHttps && net.isIP(hostname) === 0) options.servername = hostname;

    const request = (isHttps ? https : http).request(options);
    request.once("error", reject);
    request.once("response", (response) => {
      resolve({ status: response.statusCode ?? 0, headers: response.headers, body: response });
    });
    request.end();
  });
}

/** Maximum number of redirect hops followed for a remote attachment. */
const MAX_REDIRECTS = 5;

function isRedirect(status: number): boolean {
  return status === 301 || status === 302 || status === 303 || status === 307 || status === 308;
}

function parseHttpUrl(value: string | undefined, field: string): URL {
  let parsed: URL;
  try {
    parsed = new URL(value ?? "");
  } catch {
    // The raw input is never echoed: it can carry a credential in the userinfo
    // or a token in the query string, and the caller already knows what it sent.
    throw ApiError.badRequest(`Invalid attachment URL (${field}).`, {
      code: "invalid_attachment",
      param: field,
    });
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw ApiError.badRequest(`Unsupported attachment URL protocol: ${parsed.protocol}`, {
      code: "invalid_attachment",
      param: field,
    });
  }
  return parsed;
}

async function resolveLocalFile(
  source: MediaSource,
  config: Config,
  field: string,
  limitBytes: number,
  signal?: AbortSignal,
): Promise<Attachment> {
  throwIfAborted(signal, field);
  if (!config.allowLocalFiles) {
    throw ApiError.badRequest(
      "Local file attachments are disabled on this server (OPENCODE_ALLOW_LOCAL_FILES=false).",
      { code: "local_files_disabled", param: field },
    );
  }

  const requested = source.path ?? "";
  const absolute = path.resolve(requested);

  let realPath: string;
  try {
    realPath = await fsp.realpath(absolute);
  } catch {
    throw ApiError.badRequest(`Attachment file does not exist or is not readable: ${requested}`, {
      code: "attachment_not_found",
      param: field,
    });
  }

  // The candidate is canonicalised, so the roots must be too: on Windows a root
  // reached through an 8.3 short name or a junction (`RUNNER~1`, a mapped temp
  // directory) resolves to a different string than `realpath` returns for a file
  // inside it, which would reject every file under a legitimate root. A root that
  // cannot be resolved (it does not exist yet) keeps its lexical form.
  const roots = await Promise.all(
    config.allowedFileRoots.map(async (root) => {
      try {
        return await fsp.realpath(path.resolve(root));
      } catch {
        return path.resolve(root);
      }
    }),
  );

  if (!isWithinRoots(realPath, roots)) {
    // The operator's absolute roots are deployment detail, so they never reach
    // the caller; the debug log keeps them for diagnosis.
    logMediaDebug(config, { path: realPath, roots: [...config.allowedFileRoots] }, "attachment path outside roots");
    throw ApiError.badRequest("Attachment path is outside the allowed roots.", {
      code: "attachment_path_forbidden",
      param: field,
    });
  }

  // One handle owns the whole operation: the `stat` cannot disagree with the
  // bytes, and `O_NOFOLLOW` refuses a final component that was swapped for a
  // symlink between `realpath` and this open. Every failure is mapped to the
  // documented 400 codes instead of escaping as a 500.
  let handle: FileHandle | undefined;
  let buffer: Buffer;
  try {
    // Windows has no `O_NOFOLLOW`, so the final component is checked by hand:
    // reject a symlink/junction immediately before the open, then prove the
    // handle still refers to the same file (dev/ino) after the open. The POSIX
    // path keeps its single `O_NOFOLLOW` handle and is not changed.
    let openedIdentity: { dev: number; ino: number } | undefined;
    if (process.platform === "win32") {
      const linkStats = await fsp.lstat(realPath);
      if (linkStats.isSymbolicLink()) {
        throw ApiError.badRequest(`Attachment path is a symbolic link: ${requested}`, {
          code: "invalid_attachment",
          param: field,
        });
      }
      openedIdentity = { dev: linkStats.dev, ino: linkStats.ino };
    }

    // The type is proven before the open, never after it: `open()` on a FIFO, a
    // Unix socket or a device node blocks the libuv threadpool until a writer
    // appears, and one never does for a socket or a device — while no timeout
    // covers this path (`mediaFetchTimeoutMs` is remote-only), so four requests
    // naming one FIFO stall every filesystem operation in the process.
    // `realpath()` has already canonicalised the final component, so `stat()`
    // reports the file the roots check admitted; a final component swapped for a
    // symlink after this point is still refused by `O_NOFOLLOW` in the open below.
    const resolvedStats = await fsp.stat(realPath);
    if (!resolvedStats.isFile()) {
      throw ApiError.badRequest(`Attachment path is not a regular file: ${requested}`, {
        code: "invalid_attachment",
        param: field,
      });
    }

    handle = await fsp.open(realPath, fsConstants.O_RDONLY | OPEN_NOFOLLOW);
    // The path checks above are lexical and `O_NOFOLLOW` only protects the final
    // component, so a directory *inside* an allowed root that is swapped for a
    // symlink between `realpath()` and this open redirected the read outside the
    // roots while the attachment still reported the harmless in-root path. On
    // Linux the descriptor's own path (the dentry the kernel actually opened)
    // settles the question; platforms without `/proc/self/fd` keep the existing
    // name-based checks.
    const openedPath = await openedPathOf(handle);
    if (openedPath !== undefined && !isWithinRoots(openedPath, roots)) {
      throw ApiError.badRequest("Attachment path is outside the allowed roots.", {
        code: "attachment_path_forbidden",
        param: field,
      });
    }
    const stats = await handle.stat();
    if (openedIdentity !== undefined && (stats.dev !== openedIdentity.dev || stats.ino !== openedIdentity.ino)) {
      throw ApiError.badRequest(`Attachment path changed while it was being opened: ${requested}`, {
        code: "invalid_attachment",
        param: field,
      });
    }
    if (!stats.isFile()) {
      throw ApiError.badRequest(`Attachment path is not a regular file: ${requested}`, {
        code: "invalid_attachment",
        param: field,
      });
    }
    if (stats.size > limitBytes) {
      throw ApiError.badRequest(
        `Attachment is larger than the ${limitBytes}-byte limit (${stats.size} bytes).`,
        { code: "attachment_too_large", param: field },
      );
    }
    // Bounded chunked read through the same handle the `stat` came from: the
    // pre-read `stat` can be stale (a file that grows between the two calls) or
    // meaningless (procfs reports size 0 for a regular file), and `readFile()`
    // used to materialise the whole file before the cap was re-applied. The
    // shared collector enforces the same bound as the remote path.
    // A `0` from procfs means "size unknown", not "empty", and allocating a
    // zero-byte target for it would force the slow path for no benefit; anything
    // non-positive is passed as unknown.
    buffer = await collectBounded(
      readHandleChunks(handle, limitBytes, signal, field),
      limitBytes,
      () =>
        ApiError.badRequest(`Attachment is larger than the ${limitBytes}-byte limit.`, {
          code: "attachment_too_large",
          param: field,
        }),
      undefined,
      stats.size > 0 ? stats.size : undefined,
    );
  } catch (error) {
    throw localFileError(error, requested, field);
  } finally {
    if (handle !== undefined) await handle.close().catch(() => undefined);
  }

  const name = source.name ?? path.basename(realPath);
  const mime = sniffOrDeclare(buffer, source.mime, name);
  return toAttachment(buffer, mime, name, field, realPath);
}

/**
 * Path the kernel actually opened for `handle`, where the platform exposes it.
 *
 * `/proc/self/fd/N` resolves to the dentry path, so a symlinked or swapped
 * intermediate directory shows up as the real target rather than the name the
 * caller asked for. A file unlinked after the open keeps its path with a
 * `" (deleted)"` suffix, which is stripped: the bytes are the same file, and the
 * containment test still applies to where it lived. Every other platform returns
 * `undefined` and keeps the name-based checks.
 */
async function openedPathOf(handle: FileHandle): Promise<string | undefined> {
  if (process.platform !== "linux") return undefined;
  try {
    const target = await fsp.readlink(`/proc/self/fd/${handle.fd}`);
    if (target.length === 0) return undefined;
    return target.endsWith(" (deleted)") ? target.slice(0, -" (deleted)".length) : target;
  } catch {
    return undefined;
  }
}

/**
 * Map a filesystem failure on an allowed local file to the documented 400.
 *
 * `ENOENT`/`ENOTDIR` keep the historical `attachment_not_found`; the errno
 * values a caller can trigger by making a file unreadable (`EACCES`, `EPERM`,
 * `ELOOP` from `O_NOFOLLOW`, `EISDIR`, a Windows lock's `EBUSY`) and the ones a
 * non-regular final component produces (`ENXIO` for a Unix socket, `ENODEV` for a
 * device) become `invalid_attachment`. Anything else stays a 500 on purpose: an
 * unexpected errno is an operational problem, not a caller error, and must keep
 * surfacing in the logs.
 */
function localFileError(error: unknown, requested: string, field: string): ApiError {
  if (error instanceof ApiError) return error;
  const code = typeof error === "object" && error !== null ? (error as NodeJS.ErrnoException).code : undefined;

  if (code === "ENOENT" || code === "ENOTDIR") {
    return ApiError.badRequest(`Attachment file does not exist or is not readable: ${requested}`, {
      code: "attachment_not_found",
      param: field,
    });
  }
  if (
    code === "EACCES" ||
    code === "EPERM" ||
    code === "ELOOP" ||
    code === "EISDIR" ||
    code === "EBUSY" ||
    code === "ENXIO" ||
    code === "ENODEV"
  ) {
    return ApiError.badRequest(`Attachment file is not readable: ${requested}`, {
      code: "invalid_attachment",
      param: field,
    });
  }
  throw error;
}

/**
 * Remove the whitespace a MIME-wrapped base64 payload carries.
 *
 * `Buffer.from(value, "base64")` ignores CR/LF, spaces and tabs, so stripping
 * them changes nothing about the decoded bytes; it lets the encoded-length bound
 * measure the payload instead of its line wrapping.
 */
function stripBase64Whitespace(payload: string): string {
  return payload.replace(/\s+/g, "");
}

/**
 * The 400 an oversized attachment payload is refused with.
 *
 * Shared by the encoded-length guards (base64 and non-base64) and
 * `assertWithinBudget()`, so a payload refused before decoding and one refused
 * after it report the same status, code, param and message shape.
 */
function attachmentTooLarge(field: string, limitBytes: number): ApiError {
  return ApiError.badRequest(`Attachment payload is larger than the ${limitBytes}-byte limit.`, {
    code: "attachment_too_large",
    param: field,
  });
}

/**
 * Validate and decode the payload of a non-base64 `data:` URI.
 *
 * Shared by the resolving path (`resolveDataUri`) and the validation-only
 * `count_tokens` path (`assertEncodedSourceValid`), so a URI that passes the
 * pre-check is exactly one the real turn accepts: percent escapes must decode,
 * the payload must not be empty, and its actual UTF-8 byte length must fit the
 * attachment cap. The encoded-length guard stays first as a fast bound on the
 * string `decodeURIComponent()` would materialise: a payload of L characters
 * decodes to at most 3L bytes (one `%XX` escape is three characters and at most
 * one 3-byte UTF-8 sequence), so anything above `limitBytes * 3 + 8` can never
 * fit.
 */
function decodeTextDataUriPayload(payload: string, field: string, limitBytes: number): Buffer {
  if (payload.length === 0) {
    throw ApiError.badRequest("Attachment is empty.", { code: "invalid_attachment", param: field });
  }
  if (payload.length > limitBytes * 3 + 8) throw attachmentTooLarge(field, limitBytes);
  let decoded: string;
  try {
    decoded = decodeURIComponent(payload);
  } catch {
    throw ApiError.badRequest("Malformed percent-encoding in a non-base64 data URI.", {
      code: "invalid_attachment",
      param: field,
    });
  }
  const buffer = Buffer.from(decoded, "utf8");
  if (buffer.byteLength > limitBytes) throw attachmentTooLarge(field, limitBytes);
  return buffer;
}

/**
 * Refuse a base64 payload that cannot decode to the byte limit, on its encoded
 * length alone.
 *
 * The bound is the exact 4-chars-per-3-bytes ceiling (`ceil(limit * 4 / 3)`) plus
 * the padding slack, so a payload that decodes to exactly `limitBytes` still
 * passes while a payload that could never fit is refused before any decoded copy
 * is allocated. `+ 4` covers up to four bytes of trailing padding. The caller
 * strips whitespace first, so the length measured here is the encoded payload.
 */
function assertEncodedWithinLimit(payload: string, field: string, limitBytes: number): void {
  const maxEncoded = Math.ceil((limitBytes * 4) / 3) + 4;
  if (payload.length > maxEncoded) throw attachmentTooLarge(field, limitBytes);
}

const BASE64_ALPHABET = /^[A-Za-z0-9+/=_\-\s]*$/;
/** A base64 payload may only end in at most two `=` padding characters. */
const BASE64_PADDING = /^[A-Za-z0-9+/_\-\s]*={0,2}\s*$/;
/**
 * Any character `Buffer.from(value, "base64")` ignores.
 *
 * Used to skip the whitespace-stripping copy for the common payload that has no
 * line wrapping at all; the two anchored patterns above stay the authority on the
 * shape, because they run in the engine rather than a per-character JavaScript
 * loop (a hand-written validator measured slower on a 20 MiB payload).
 */
const BASE64_WHITESPACE = /\s/;

/**
 * Reject a payload that is not a base64 encoding, without decoding it.
 *
 * `Buffer.from(value, "base64")` ignores everything after a dangling character,
 * so a corrupted payload was inlined as shortened media instead of being
 * refused: `"AAAAA"` decoded to three bytes and `"AAA=="` to two. Canonical
 * base64 has a length that is a multiple of four once padded, and an unpadded
 * payload may end on a 2- or 3-character quantum but never on a single leftover
 * character (P-08).
 *
 * The alphabet and padding patterns run on the payload as it arrived (they
 * tolerate whitespace, so a caller that did not strip it is still checked
 * as-is); the length check measures the whitespace-stripped payload, because the
 * line wrapping of a MIME-wrapped payload carries no bytes.
 *
 * Shared with the `count_tokens` path (P-19), which never decodes but must
 * refuse the same shapes.
 */
function assertBase64Shape(payload: string, field: string): void {
  // Callers hand over a whitespace-stripped payload, so the copy is only made for
  // a payload that still carries line wrapping: the shape walk used to strip a
  // second time (and `trim()` a 20 MiB string) on every call.
  const cleaned = BASE64_WHITESPACE.test(payload) ? stripBase64Whitespace(payload) : payload;
  if (cleaned.length === 0) {
    throw ApiError.badRequest("Attachment payload is empty.", { code: "invalid_attachment", param: field });
  }
  if (!BASE64_ALPHABET.test(payload) || !BASE64_PADDING.test(payload)) {
    throw ApiError.badRequest("Attachment payload is not valid base64.", {
      code: "invalid_attachment",
      param: field,
    });
  }
  const remainder = cleaned.length % 4;
  if (remainder === 1 || (cleaned.endsWith("=") && remainder !== 0)) {
    throw ApiError.badRequest("Attachment payload is not valid base64.", {
      code: "invalid_attachment",
      param: field,
    });
  }
}

/**
 * Validate a source's encoded payload without fetching or decoding it.
 *
 * `count_tokens` answers without resolving media, so it used to accept
 * `data: ""`, a non-base64 alphabet or an oversized payload that `/v1/messages`
 * refuses with 400 `invalid_attachment` (P-19). The shape and the encoded-length
 * bound are the same checks the resolver applies before its decode, and a source
 * with no non-empty payload or an empty data-URI payload is refused exactly as
 * the real turn refuses it, so a payload that passes here is exactly the one the
 * real turn would accept (P0-3).
 *
 * A `url` source is not validated: its size is unknown until it is downloaded,
 * which the count path deliberately never does.
 */
export function assertEncodedSourceValid(source: MediaSource, field: string, limitBytes: number): void {
  // Mirrors the `provided` check `resolveSource()` runs before it dispatches: an
  // absent payload (an empty `url`, an empty `base64`, an empty `dataUri`) is a
  // source-less attachment to the real turn, so the count path must not answer
  // 200 for it.
  const hasPayload = [source.dataUri, source.base64, source.url, source.path].some(
    (value) => typeof value === "string" && value.length > 0,
  );
  if (!hasPayload) {
    throw ApiError.badRequest("Attachment has no source: provide dataUri, base64, url or path.", {
      code: "invalid_attachment",
      param: field,
    });
  }

  if (source.base64 !== undefined) {
    const payload = stripBase64Whitespace(source.base64);
    assertEncodedWithinLimit(payload, field, limitBytes);
    assertBase64Shape(payload, field);
    return;
  }
  if (source.dataUri !== undefined) {
    const match = DATA_URI_PATTERN.exec(source.dataUri);
    if (!match) {
      throw ApiError.badRequest("Malformed data URI in attachment.", { code: "invalid_attachment", param: field });
    }
    const meta = match[1] ?? "";
    const payload = match[2] ?? "";
    if (DATA_URI_BASE64_FLAG.test(meta)) {
      const encoded = stripBase64Whitespace(payload);
      assertEncodedWithinLimit(encoded, field, limitBytes);
      assertBase64Shape(encoded, field);
      return;
    }
    // Same routine the real turn runs: it rejects an empty payload, malformed
    // percent escapes and a decoded UTF-8 byte length above the cap (P0-3,
    // B-13). The decoded buffer is discarded because the count path never
    // retains media; the non-base64 payload is already bounded by the guard.
    decodeTextDataUriPayload(payload, field, limitBytes);
  }
}

function decodeBase64(payload: string, field: string): Buffer {
  // The byte bound was applied to the whitespace-stripped encoded length before
  // this function was entered; the shape check is shared with the count path.
  assertBase64Shape(payload, field);
  // `Buffer` ignores whitespace; only base64url alphabets need a swap.
  const normalised = payload.includes("-") || payload.includes("_") ? payload.replace(/-/g, "+").replace(/_/g, "/") : payload;
  const buffer = Buffer.from(normalised, "base64");
  if (buffer.byteLength === 0) {
    throw ApiError.badRequest("Attachment payload decoded to zero bytes.", {
      code: "invalid_attachment",
      param: field,
    });
  }
  return buffer;
}

function sniffOrDeclare(buffer: Buffer, declaredMime: string | undefined, name: string | undefined): string {
  const fromName = name ? mimeFromFileName(name) : undefined;
  // A declared type (`media_type`, `mime_type`, a remote `Content-Type`) or a
  // name-derived one reaches the upstream `data:` URI verbatim, so anything that
  // is not a `type/subtype` token is dropped here instead of embedded. The order
  // matches the historical precedence: declaration, then the file name.
  const fallback = normaliseMimeType(declaredMime ?? "") ?? normaliseMimeType(fromName ?? "");
  const sniffed = sniffMime(buffer, fallback);
  // Sniffing wins for well-known binary signatures; otherwise keep the declared type.
  if (sniffed !== "application/octet-stream") return sniffed;
  return fallback ?? "application/octet-stream";
}

function toAttachment(
  buffer: Buffer,
  mime: string,
  name: string | undefined,
  field: string,
  origin: string,
): Attachment {
  if (buffer.byteLength === 0) {
    throw ApiError.badRequest("Attachment is empty.", { code: "invalid_attachment", param: field });
  }
  return {
    data: buffer.toString("base64"),
    mime,
    kind: kindFromMime(mime),
    ...(name ? { name } : {}),
    origin,
    size: buffer.byteLength,
  };
}

/**
 * Decoded bytes an attachment retains.
 *
 * `Attachment.size` is optional in the frozen model even though this module
 * always sets it; the base64 fallback keeps the budget honest if one ever
 * arrives without it.
 */
function retainedBytes(attachment: Attachment): number {
  return attachment.size ?? Math.floor((attachment.data.length * 3) / 4);
}

function assertWithinBudget(
  bytes: number,
  config: Config,
  field: string,
  name: string | undefined,
  limitBytes: number = config.maxAttachmentBytes,
): void {
  if (bytes > limitBytes) {
    throw ApiError.badRequest(
      `Attachment${name ? ` '${name}'` : ""} is ${bytes} bytes, above the ${limitBytes}-byte limit.`,
      { code: "attachment_too_large", param: field },
    );
  }
}

/** Per-read allocation ceiling for a bounded read (remote or local). */
const MEDIA_READ_CHUNK_BYTES = 64 * 1024;

/**
 * Concatenate a chunk source, refusing to retain more than `maxBytes`.
 *
 * The bound is checked before each chunk is pushed, so the worst case retention is
 * one chunk past the limit. Shared by the remote (`readBounded`) and local
 * (`readHandleChunks`) paths so a single check covers both — `FileHandle.readFile()`
 * used to grow its buffer to whatever the file contained and only then have the
 * cap re-applied.
 *
 * `expectedBytes` is the length the source declared up front (`content-length`,
 * a `stat` size). A zero or absent figure means "unknown": a chunked response
 * carries no `content-length` and is passed as `0`, which used to preallocate
 * `Buffer.allocUnsafe(0)` and send the first chunk down the fallback this fast
 * path exists to avoid. When the length is known and plausible the bytes are
 * copied straight into one allocation, instead of accumulating a chunk list and
 * then paying `Buffer.concat()` for a full second copy of the payload. At the
 * shipped defaults a 20 MiB attachment used to hold ~40 MiB live at the peak;
 * both call sites now pass their declared length.
 */
export async function collectBounded(
  source: AsyncIterable<Uint8Array | string>,
  maxBytes: number,
  tooLarge: () => ApiError,
  onOverflow?: () => void,
  expectedBytes?: number,
): Promise<Buffer> {
  // A declared length is only a hint: `content-length` can be absent, wrong, or
  // larger than the cap. Preallocating the exact figure when it is sane avoids
  // the `Buffer.concat()` copy on the common path; anything else accumulates a
  // chunk list exactly as before. `0` means "unknown", not "empty": a chunked
  // response declares nothing, so the loop must not enter the fast path only to
  // fall straight back out of it (P1-3).
  const target =
    expectedBytes !== undefined &&
    Number.isSafeInteger(expectedBytes) &&
    expectedBytes > 0 &&
    expectedBytes <= maxBytes
      ? Buffer.allocUnsafe(expectedBytes)
      : undefined;

  const chunks: Buffer[] = [];
  let total = 0;
  // True while `total` counts bytes already written into `target`.
  let filling = target !== undefined;

  for await (const chunk of source) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);

    if (filling && target !== undefined && total + buffer.byteLength <= target.byteLength) {
      target.set(buffer, total);
      total += buffer.byteLength;
      continue;
    }

    if (filling && target !== undefined) {
      // The source produced more than it declared. Hand the bytes written so far
      // over to the chunk list; its cap check below then covers the remainder.
      // `total` resets to 0 because the slice is the first entry of the list.
      const carried = total;
      chunks.push(target.subarray(0, carried));
      filling = false;
    }

    total += buffer.byteLength;
    if (total > maxBytes) {
      onOverflow?.();
      throw tooLarge();
    }
    chunks.push(buffer);
  }

  // The declared length is a hint, not a promise: a `content-length` can overstate
  // the body (a truncated response) and a `stat` size can be stale by the time the
  // read ends. Returning `target` unchanged in that case handed the caller
  // `allocUnsafe` memory that was never written — the tail became part of the
  // attachment and was base64-encoded into the upstream data URI. Slicing to the
  // bytes actually received keeps the length exact.
  if (filling && target !== undefined && chunks.length === 0) return target.subarray(0, total);
  return Buffer.concat(chunks, total);
}

/**
 * Yield a file's bytes in bounded chunks.
 *
 * Each iteration allocates at most `min(64 KiB, limitBytes + 1 - offset)`, so a
 * file that grows between the `stat` and EOF cannot be fully materialised before
 * the cap rejects it: the collector throws on the first chunk that pushes the
 * total past `limitBytes`.
 */
async function* readHandleChunks(
  handle: FileHandle,
  limitBytes: number,
  signal?: AbortSignal,
  field = "attachment",
): AsyncGenerator<Uint8Array> {
  let offset = 0;

  for (;;) {
    // A local read is chunked and awaited, so a disconnect must be observed
    // between chunks rather than after the whole file was materialised.
    throwIfAborted(signal, field);
    const remaining = limitBytes + 1 - offset;
    if (remaining <= 0) return;
    const size = Math.min(MEDIA_READ_CHUNK_BYTES, remaining);
    const chunk = Buffer.allocUnsafe(size);
    const { bytesRead } = await handle.read(chunk, 0, size, offset);
    if (bytesRead === 0) return;
    offset += bytesRead;
    yield bytesRead === size ? chunk : chunk.subarray(0, bytesRead);
  }
}

async function readBounded(
  body: http.IncomingMessage,
  maxBytes: number,
  field: string,
  declaredBytes?: number,
): Promise<Buffer> {
  return collectBounded(
    body as AsyncIterable<Buffer | string | Uint8Array>,
    maxBytes,
    () =>
      ApiError.badRequest(`Attachment download exceeded the ${maxBytes}-byte limit.`, {
        code: "attachment_too_large",
        param: field,
      }),
    () => body.destroy(),
    declaredBytes,
  );
}

function deriveName(url: URL, mime: string | undefined): string | undefined {
  const base = path.basename(url.pathname);
  if (base && base !== "/" && base !== ".") return base;
  if (!mime) return undefined;
  const extension = MIME_SAMPLE_EXTENSIONS[mime];
  return extension ? `attachment.${extension}` : "attachment";
}

const MIME_SAMPLE_EXTENSIONS: Record<string, string> = {
  "image/png": "png",
  "image/jpeg": "jpg",
  "image/gif": "gif",
  "image/webp": "webp",
  "application/pdf": "pdf",
  "audio/mpeg": "mp3",
  "audio/wav": "wav",
  "video/mp4": "mp4",
  "video/webm": "webm",
};

/** True when a hostname resolves to a non-public address. */
export function isPrivateHost(hostname: string): boolean {
  let host = hostname.replace(/^\[|\]$/g, "").toLowerCase();

  // A zone identifier (`fe80::1%eth0`, and the `%25eth0` spelling a WHATWG URL
  // may still carry) selects a local interface: strip it *before* anything
  // classifies the address, because `net.isIP()` and every parser below reject
  // the `%zone` suffix and used to call a link-local address public.
  const zone = host.indexOf("%");
  if (zone !== -1) host = host.slice(0, zone);

  // IPv4-mapped IPv6, in either the dotted form (`::ffff:127.0.0.1`) or the
  // normalised hex form WHATWG URL produces (`::ffff:7f00:1`).
  const mapped = embeddedIpv4(host);
  if (mapped !== undefined) host = mapped;

  // DNS names get the name-based checks only: a hostname that merely starts
  // with `fc`, `fd` or `fe` (fcbank.com, fdic.gov, ...) is not an IPv6 range.
  if (!host.includes(":")) return isPrivateHostname(host);
  return isPrivateIpv6(host);
}

/**
 * Convert an IPv4-embedding IPv6 literal to dotted IPv4.
 *
 * Three spellings put an IPv4 address in the last 32 bits: IPv4-mapped
 * (`::ffff:a.b.c.d`, `g5 === 0xffff`), IPv4-compatible (`::a.b.c.d`, `g5 === 0`),
 * and the RFC 2765 SIIT / IPv4-translated form (`::ffff:0:a.b.c.d`, which has the
 * marker in `g4`). The first two are recognised by the prefix alone; the third is
 * why `::ffff:0:169.254.169.254` used to fall through the IPv6 checks and be
 * reported public. Only these embedding prefixes are decoded — the last 32 bits
 * of an arbitrary public literal are not an embedded IPv4 address (`2001:db8::1`
 * ends in `0.0.0.1` but stays public).
 */
function embeddedIpv4(host: string): string | undefined {
  if (!host.includes(":")) return undefined;
  const groups = expandIpv6(host);
  if (groups === undefined) return undefined;
  const [g0, g1, g2, g3, g4, g5, g6, g7] = groups as [
    number,
    number,
    number,
    number,
    number,
    number,
    number,
    number,
  ];
  const zeroPrefix = g0 === 0 && g1 === 0 && g2 === 0 && g3 === 0;
  const mapped = zeroPrefix && g4 === 0 && g5 === 0xffff;
  const compatible = zeroPrefix && g4 === 0 && g5 === 0;
  // RFC 2765 `::ffff:0:0/96`: the `0xffff` marker moves to `g4`, the IPv4
  // address stays in the last 32 bits. The whole `0000::/8` block is reserved, so
  // admitting every `g5` here cannot classify a globally routable address.
  const translated = zeroPrefix && g4 === 0xffff;
  if (!mapped && !compatible && !translated) return undefined;
  return `${(g6 >> 8) & 0xff}.${g6 & 0xff}.${(g7 >> 8) & 0xff}.${g7 & 0xff}`;
}

/**
 * Expand an IPv6 literal into its eight 16-bit groups.
 *
 * The caller may hand over any spelling `net.isIP()` accepts, including the
 * fully written `0:0:0:0:0:ffff:7f00:1`, a compressed `::ffff:7f00:1` and a
 * dotted tail (`::ffff:127.0.0.1`). Normalising here is what makes
 * `isPrivateHost()` correct for input that has not been through `new URL()`.
 * A `%zone` suffix is stripped by the caller first: it is interface metadata,
 * not part of the literal, and no parser below accepts it.
 */
function expandIpv6(host: string): number[] | undefined {
  let value = host;
  const lastColon = value.lastIndexOf(":");
  const tail = lastColon === -1 ? value : value.slice(lastColon + 1);
  if (tail.includes(".")) {
    const octets = parseIpv4(tail);
    if (octets === undefined) return undefined;
    const high = (octets[0] << 8) | octets[1];
    const low = (octets[2] << 8) | octets[3];
    value = `${value.slice(0, lastColon + 1)}${high.toString(16)}:${low.toString(16)}`;
  }

  const halves = value.split("::");
  if (halves.length > 2) return undefined;

  const parseGroups = (part: string): number[] | undefined => {
    if (part === "") return [];
    const parts = part.split(":");
    if (parts.some((group) => !/^[0-9a-f]{1,4}$/.test(group))) return undefined;
    return parts.map((group) => Number.parseInt(group, 16));
  };

  if (halves.length === 1) {
    const groups = parseGroups(halves[0] ?? "");
    return groups !== undefined && groups.length === 8 ? groups : undefined;
  }

  const head = parseGroups(halves[0] ?? "");
  const tailGroups = parseGroups(halves[1] ?? "");
  if (head === undefined || tailGroups === undefined) return undefined;
  const zeros = 8 - head.length - tailGroups.length;
  if (zeros < 1) return undefined;
  return [...head, ...new Array<number>(zeros).fill(0), ...tailGroups];
}

function isPrivateHostname(host: string): boolean {
  if (host === "") return false;
  // A trailing dot is the absolute form of a DNS name (`localhost.`); it names
  // the same host, so trailing dots are removed before the name table is
  // consulted. Removing exactly one was not enough: `localhost..` is a legal
  // absolute spelling that the WHATWG parser preserves verbatim, and it slipped
  // past every name-based rule here (the later address check still caught the
  // dial, but the guard is exported and documented as the host classifier).
  const name = host.replace(/\.+$/, "");
  if (name === "localhost" || name.endsWith(".localhost")) return true;
  if (name.endsWith(".local") || name.endsWith(".internal") || name.endsWith(".home.arpa")) return true;
  // Parsed from `name`, not `host`: the trailing dot was stripped for the name
  // rules above and the address parser used to receive the un-stripped spelling,
  // so `127.0.0.1.` classified public.
  const octets = parseIpv4(name);
  return octets !== undefined && isPrivateIpv4(octets);
}

/**
 * Parse an IPv4 address in every spelling the WHATWG URL parser accepts.
 *
 * `new URL()` canonicalises `0177.0.0.1`, `0x7f.0.0.1` and the single-integer
 * form (`2130706433`) into dotted decimal, so `resolveAttachment()` normally
 * only sees the canonical spelling. `isPrivateHost()` is exported and documented
 * to classify any spelling, though, and matching on raw text made those forms
 * look public. A last part wider than 255 spans the remaining octets (`127.1`),
 * exactly like the URL parser, and a trailing dot is the absolute form.
 */
function parseIpv4(host: string): [number, number, number, number] | undefined {
  const parts = host.split(".");
  if (parts.length > 1 && parts[parts.length - 1] === "") parts.pop();
  if (parts.length === 0 || parts.length > 4) return undefined;

  const numbers: number[] = [];
  for (const part of parts) {
    let value: number;
    if (/^0[xX][0-9a-fA-F]+$/.test(part)) value = Number.parseInt(part.slice(2), 16);
    else if (/^0[0-7]+$/.test(part)) value = Number.parseInt(part.slice(1), 8);
    else if (/^\d+$/.test(part)) value = Number(part);
    else return undefined;
    if (!Number.isSafeInteger(value) || value < 0) return undefined;
    numbers.push(value);
  }

  const last = numbers.length - 1;
  for (let index = 0; index < last; index += 1) {
    if ((numbers[index] as number) > 255) return undefined;
  }
  const lastValue = numbers[last] as number;
  if (lastValue >= 256 ** (4 - last)) return undefined;

  let combined = lastValue;
  for (let index = 0; index < last; index += 1) {
    combined += (numbers[index] as number) * 256 ** (3 - index);
  }
  return [(combined >>> 24) & 0xff, (combined >>> 16) & 0xff, (combined >>> 8) & 0xff, combined & 0xff];
}

function isPrivateIpv4(octets: readonly [number, number, number, number]): boolean {
  const [a, b] = octets;
  if (a === 0 || a === 10 || a === 127) return true;
  if (a === 169 && b === 254) return true;
  if (a === 172 && b >= 16 && b <= 31) return true;
  if (a === 192 && b === 168) return true;
  if (a === 192 && b === 0) return true;
  if (a === 198 && (b === 18 || b === 19)) return true;
  if (a === 100 && b >= 64 && b <= 127) return true;
  // Multicast (224/4), reserved (240/4) and the limited broadcast address.
  if (a >= 224) return true;
  return false;
}

function isPrivateIpv6(host: string): boolean {
  // Anything with a colon that is not an address `net` accepts is meaningless
  // as a hostname (more than one colon cannot be a port suffix either), so it is
  // classified private rather than allowed through unclassified.
  if (net.isIP(host) !== 6) return true;
  // Classify from the expanded groups, never from the textual prefix: a
  // leading-zero spelling (`0fd0::1`) or a dotted tail used to slip past the
  // `fc`/`fd`/`fe`/`64:ff9b:` string tests even though it names the same range.
  const groups = expandIpv6(host);
  if (groups === undefined) return true;
  const g0 = groups[0] as number;
  const g1 = groups[1] as number;
  // Unspecified `::` and loopback `::1`.
  if (groups.every((group) => group === 0)) return true;
  if (groups[7] === 1 && groups.slice(0, 7).every((group) => group === 0)) return true;
  // Unique-local fc00::/7 and link-local fe80::/10.
  if ((g0 & 0xfe00) === 0xfc00) return true;
  if ((g0 & 0xffc0) === 0xfe80) return true;
  // Deprecated site-local fec0::/10 and multicast ff00::/8.
  if ((g0 & 0xffc0) === 0xfec0) return true;
  if ((g0 & 0xff00) === 0xff00) return true;
  // Transition mechanisms that can carry another address family: NAT64
  // (64:ff9b::/96), 6to4 (2002::/16) and Teredo (2001::/32).
  if (g0 === 0x0064 && g1 === 0xff9b) return true;
  if (g0 === 0x2002) return true;
  if (g0 === 0x2001 && g1 === 0x0000) return true;
  // ISATAP: the interface identifier is `0:5efe:<ipv4>`.
  if (groups[4] === 0 && groups[5] === 0x5efe) return true;
  // The last 32 bits of a literal that is not caught above can still be an
  // embedded IPv4 address (the IPv4-mapped, IPv4-compatible and RFC 2765 SIIT
  // forms): classify it through the IPv4 rules instead of trusting the outer
  // spelling. `embeddedIpv4()` only returns a value for those embedding
  // prefixes, so a plain `2001:db8::1` stays public. `isPrivateHost()` already
  // applies the same conversion before this function is reached; this is the
  // defence-in-depth check for a caller that reaches `isPrivateIpv6()` directly.
  const embedded = embeddedIpv4(host);
  if (embedded !== undefined) {
    const octets = parseIpv4(embedded);
    if (octets !== undefined) return isPrivateIpv4(octets);
  }
  return false;
}

/** True when a path is the root itself or lives below one of the roots. */
export function isWithinRoots(candidate: string, roots: readonly string[]): boolean {
  const resolved = path.resolve(candidate);
  for (const root of roots) {
    const rootPath = path.resolve(root);
    if (resolved === rootPath) return true;
    const relative = path.relative(rootPath, resolved);
    // Separator-aware traversal test: `..foo` is a legal child directory name,
    // while `..` and `../evil` (or `..\evil`) escape the root.
    if (relative !== "" && !path.isAbsolute(relative) && relative !== ".." && !relative.startsWith(`..${path.sep}`)) {
      return true;
    }
  }
  return false;
}
