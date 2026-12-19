/**
 * Minimal server-sent-event writer.
 *
 * Routed through `reply.hijack()` so the response is written directly to the
 * socket: every surface needs full control over framing, flushing and
 * keep-alives, which Fastify's serialisers would otherwise interfere with.
 *
 * Backpressure: `raw.write()` returns `false` once the socket's buffer is full.
 * That result used to be discarded, so a slow reader could not throttle the
 * producer and the queue behind it grew without bound. `drain()` now resolves
 * when the socket has caught up (or after a bounded wait); when that wait
 * expires the writer is marked `stalled`, closed and its socket destroyed, so the
 * producer stops instead of queueing into a socket that is still full.
 * `closedSignal` is aborted as soon as the connection dies **or** a drain
 * deadline expires, so a producer can stop even if it never calls
 * `createDisconnectSignal()`.
 */
import type { FastifyReply } from "fastify";
import type { Config } from "../config.js";

export interface SseWriterOptions {
  /** Emit a comment frame every N ms to defeat idle proxies. Default 15000. */
  heartbeatMs?: number;
  /** Extra response headers. */
  headers?: Record<string, string>;
  onClose?: () => void;
  /**
   * Longest a `drain()` call waits for a backed-up socket before releasing the
   * producer. Default 5000; `0` makes `drain()` resolve immediately. Expiry
   * marks the writer `stalled` and closes it (see `stalled`).
   */
  drainTimeoutMs?: number;
}

/** Default bound for one backpressure wait. */
export const DEFAULT_DRAIN_TIMEOUT_MS = 5_000;

/** The writer options derived from the server config. */
export function sseWriterOptions(
  config: Pick<Config, "sseHeartbeatMs" | "sseDrainTimeoutMs">,
): Pick<SseWriterOptions, "heartbeatMs" | "drainTimeoutMs"> {
  return {
    heartbeatMs: config.sseHeartbeatMs,
    drainTimeoutMs: config.sseDrainTimeoutMs,
  };
}

/** Compose the caller's disconnect signal with the writer's closed signal. */
export function combineStreamSignal(signal: AbortSignal | undefined, writer: SseWriter): AbortSignal {
  return AbortSignal.any(signal === undefined ? [writer.closedSignal] : [signal, writer.closedSignal]);
}

export class SseWriter {
  readonly #reply: FastifyReply;
  readonly #options: SseWriterOptions;
  readonly #closedController = new AbortController();
  #heartbeat?: NodeJS.Timeout;
  #closed = false;
  #pendingDrain: Promise<void> | undefined;
  #resolveDrain: (() => void) | undefined;
  #drainTimedOut = false;

  constructor(reply: FastifyReply, options: SseWriterOptions = {}) {
    this.#reply = reply;
    this.#options = options;
  }

  get closed(): boolean {
    return this.#closed;
  }

  /**
   * True once a `drain()` wait expired with the socket still backed up.
   *
   * A stalled writer is also closed: the consumer stopped reading, so the
   * producer is told to stop (through `closedSignal`) instead of queueing
   * frames the reader will never take.
   */
  get stalled(): boolean {
    return this.#drainTimedOut;
  }

  /** Aborted when the connection closes, whether via `close()` or a dead socket. */
  get closedSignal(): AbortSignal {
    return this.#closedController.signal;
  }

  /** Send the SSE response headers and start the stream. */
  open(): void {
    const raw = this.#reply.raw;
    raw.writeHead(200, {
      // `reply.hijack()` below stops Fastify from serialising the reply itself,
      // so anything a hook attached (CORS, `x-request-id`, ...) has to be copied
      // into the head explicitly; the SSE headers always win.
      ...(this.#reply.getHeaders() as Record<string, string | number | readonly string[]>),
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      connection: "keep-alive",
      "x-accel-buffering": "no",
      ...this.#options.headers,
    });
    raw.flushHeaders?.();
    this.#reply.hijack();

    const heartbeatMs = this.#options.heartbeatMs ?? 15_000;
    if (heartbeatMs > 0) {
      this.#heartbeat = setInterval(() => this.comment("keep-alive"), heartbeatMs);
      this.#heartbeat.unref?.();
    }

    raw.on("close", () => this.#handleClose());
    raw.on("error", () => this.#handleClose());
  }

  /**
   * Write a `data:` frame, optionally with a named event.
   *
   * CR and LF terminate an SSE field, so a caller-supplied value carrying either
   * could otherwise inject a frame of its own (a bogus `event:` line, a second
   * `data:` payload, a `retry:`) into the stream the client parses. Both fields
   * are therefore normalised instead of emitted verbatim:
   *
   * - one or more `\r\n` / `\r` / `\n` line terminators in `data` split it into
   *   multiple `data:` lines, exactly like a lone `\n` already did. SSE strips
   *   one optional space after the colon, so a payload is reproduced line for
   *   line and joining the lines with `\n` restores it;
   * - a line terminator in `event` would create a second field, so it becomes a
   *   single space: the frame keeps one `event:` line and the name stays
   *   readable instead of silently truncating the event for the client.
   *
   * These are pure frame-construction rules: every wire byte a current call site
   * produces (no CR/LF in the event, payload split on `\n`) is unchanged.
   */
  send(data: string | object, event?: string): void {
    if (this.#closed) return;
    const payload = typeof data === "string" ? data : JSON.stringify(data);
    let frame = "";
    if (event) frame += `event: ${sanitiseEventName(event)}\n`;
    // One line is the answer for every JSON frame (a JSON body cannot carry a raw
    // newline), and the split plus its array are the slowest way to ask. The test
    // covers a lone CR as well as LF, so a payload that does need splitting still
    // takes the exact path it did before.
    if (NEEDS_SPLIT.test(payload)) {
      for (const line of splitSseLines(payload)) frame += `data: ${line}\n`;
    } else {
      frame += `data: ${payload}\n`;
    }
    frame += "\n";
    this.#write(frame);
  }

  /** Write a comment frame (used for keep-alives). */
  comment(text: string): void {
    // A heartbeat is only useful while the socket is accepting frames: writing
    // one into a backed-up socket adds a frame the reader will never take.
    if (this.#closed || this.#pendingDrain !== undefined) return;
    this.#write(`: ${text}\n\n`);
  }

  /**
   * Resolves once the socket has caught up after the last backed-up write.
   *
   * Calling it when nothing is backed up returns immediately, so a producer can
   * await it after every frame without adding latency on a healthy connection.
   */
  drain(): Promise<void> {
    return this.#pendingDrain ?? Promise.resolve();
  }

  /** Terminate the stream. */
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#heartbeat) clearInterval(this.#heartbeat);
    this.#heartbeat = undefined;
    this.#releaseDrain();
    if (!this.#closedController.signal.aborted) this.#closedController.abort();
    try {
      this.#reply.raw.end();
    } catch {
      /* socket already gone */
    }
    this.#notifyClose();
  }

  /**
   * Invoke the caller's close hook without letting it escape.
   *
   * `onClose` is called from three places, two of which are not under the
   * producer's control: the socket `close`/`error` listeners and the
   * drain-deadline timer callback. A throw from those lands in a `node:http`
   * emitter or a `Timeout` callback, i.e. an `uncaughtException`, and the entry
   * point answers that with `process.exit(1)` — so one slow reader plus one
   * throwing hook took the whole gateway down and abandoned every other
   * in-flight turn. `#write` already guards the socket for the same reason.
   */
  #notifyClose(): void {
    try {
      this.#options.onClose?.();
    } catch {
      /* a broken observer must not fail the connection it merely watched */
    }
  }

  #write(chunk: string): void {
    // Never queue into a socket whose drain deadline already expired: the reader
    // is gone, and `#handleClose()` below has aborted `closedSignal` so the
    // producer stops. Dropping the frame while the producer still believes it
    // was delivered is not an option — the abort is what ends the turn.
    if (this.#closed || this.#drainTimedOut) return;
    try {
      if (this.#reply.raw.write(chunk) === false) this.#awaitDrain();
    } catch {
      this.#handleClose();
    }
  }

  /**
   * Bound the wait for a full socket buffer.
   *
   * The producer blocks on `drain()` instead of the writer queueing frames: a
   * reader that never catches up releases the producer after `drainTimeoutMs`,
   * and the expiry is recorded as a stall. The writer then closes itself, which
   * aborts `closedSignal` so the producer's abort path ends the turn, and drops
   * every later frame instead of appending it to a socket that is still full.
   */
  #awaitDrain(): void {
    if (this.#pendingDrain !== undefined || this.#closed) return;
    const raw = this.#reply.raw;
    const timeoutMs = Math.max(0, this.#options.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS);
    if (timeoutMs === 0) return;

    this.#pendingDrain = new Promise<void>((resolve) => {
      let timer: NodeJS.Timeout | undefined;
      let timedOut = false;
      const done = (): void => {
        if (timer !== undefined) clearTimeout(timer);
        raw.off("drain", done);
        raw.off("close", done);
        raw.off("error", done);
        this.#pendingDrain = undefined;
        this.#resolveDrain = undefined;
        if (timedOut) {
          // The socket never drained inside the deadline, so the consumer is not
          // reading. Record the stall and terminate the stream: mark the writer
          // closed (drops further frames, stops the heartbeat) and abort
          // `closedSignal` so the producer's abort path stops the upstream turn.
          this.#drainTimedOut = true;
          this.#handleClose();
          // A socket that has not drained within the deadline is not coming back.
          // Destroy it instead of parking the connection (and its buffers) until
          // the process exits; the "close" event also feeds the client-disconnect
          // signal every surface watches, so the upstream turn is interrupted
          // rather than left to run after the reader is gone.
          try {
            raw.destroy();
          } catch {
            /* already gone */
          }
        }
        resolve();
      };
      this.#resolveDrain = done;
      raw.once("drain", done);
      raw.once("close", done);
      raw.once("error", done);
      timer = setTimeout(() => {
        timedOut = true;
        done();
      }, timeoutMs);
      timer.unref?.();
    });
  }

  #releaseDrain(): void {
    this.#resolveDrain?.();
  }

  #handleClose(): void {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#heartbeat) clearInterval(this.#heartbeat);
    this.#heartbeat = undefined;
    this.#releaseDrain();
    if (!this.#closedController.signal.aborted) this.#closedController.abort();
    this.#notifyClose();
  }
}

/**
 * Split a `data` payload into the lines one SSE frame carries.
 *
 * SSE ends a line at CRLF, a lone CR or a lone LF, so all three are terminators
 * here; splitting on `\n` alone let a payload with a lone CR smuggle framing
 * into the stream. Splitting (rather than rejecting) keeps a multi-line payload
 * byte-identical to the historical `\n`-only behaviour.
 */
const NEEDS_SPLIT = /[\r\n]/;

function splitSseLines(payload: string): string[] {
  return payload.split(/\r\n|\r|\n/);
}

/**
 * Remove the line terminators that would end the `event:` field early.
 *
 * A replacement rather than a rejection: `event` is often operator-configured
 * (`OPENCODE_NATIVE_TOOL_EVENT`), and throwing would fail a live stream over a
 * configuration typo. A space keeps the name on one line and readable.
 */
function sanitiseEventName(event: string): string {
  return event.replace(/[\r\n]/g, " ");
}
