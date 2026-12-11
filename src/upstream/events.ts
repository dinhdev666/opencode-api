/**
 * Server-sent-event hub for `GET /api/event`.
 *
 * A single upstream subscription is shared by every in-flight completion; events
 * are dispatched to listeners keyed by session id. The stream is documented as
 * volatile by OpenCode ("a slow consumer overflows and fails the stream, and
 * events during disconnection are missed"), so the hub reconnects automatically
 * and notifies subscribers so they can reconcile by polling.
 */
import type { Config } from "../config.js";
import type { Logger } from "../logger.js";
import type { Metrics } from "../metrics/registry.js";
import type { OpencodeEvent } from "../types/opencode.js";
import { authHeaders, type UpstreamProcess } from "./process.js";

export type EventListener = (event: OpencodeEvent) => void;
export type ReconnectListener = () => void;

/** Documented upstream heartbeat period; three missed beats mean a half-open socket. */
const HEARTBEAT_INTERVAL_MS = 15_000;
const IDLE_READ_TIMEOUT_MS = HEARTBEAT_INTERVAL_MS * 3;

/** Initial reconnect delay; doubles up to `MAX_RECONNECT_DELAY_MS`. */
const INITIAL_RECONNECT_DELAY_MS = 250;
const MAX_RECONNECT_DELAY_MS = 5_000;

/**
 * A connection must stay up this long before the backoff is reset.
 *
 * An upstream that accepts `/api/event` and immediately ends the body (the
 * documented slow-consumer overflow) used to reset the delay as soon as the
 * response head arrived, pinning it at 250 ms and reconnecting four times per
 * second for the life of the process.
 */
const HEALTHY_CONNECTION_MS = 5_000;

/**
 * Hard cap on the unterminated frame remainder kept between reads.
 *
 * A stream that never sends a blank line would otherwise grow the buffer without
 * bound, and every chunk would rescan the whole buffer (`findBoundary()` runs from
 * offset 0), i.e. O(buffer) per chunk and quadratic CPU for the life of the
 * stream. An upstream frame is a few KiB at most, so 1 MiB is far above any
 * legitimate frame while keeping the rescan cost flat.
 */
const MAX_FRAME_BUFFER_BYTES = 1024 * 1024;

type ReconnectReason = "idle" | "ended" | "rejected";

export interface EventHubOptions {
  /** Override the idle-read watchdog; tests use a small value instead of waiting 45 s. */
  idleTimeoutMs?: number;
}

export class EventHub {
  readonly #upstream: UpstreamProcess;
  readonly #log: Logger;
  readonly #metrics: Metrics;
  readonly #idleTimeoutMs: number;

  #controller?: AbortController;
  #running = false;
  /**
   * Incremented by `stop()`; every loop stamps the generation it was started
   * with and exits as soon as it no longer matches.
   *
   * Without this, a `stop()` while the loop is parked in the reconnect delay
   * followed by a `start()` leaves the old loop alive: it wakes up, observes
   * `#running === true` again and consumes a second upstream stream in parallel,
   * delivering every frame twice.
   */
  #generation = 0;
  #connected = false;
  #reconnectDelayMs = INITIAL_RECONNECT_DELAY_MS;
  /** When `server.connected` was parsed on the current connection. */
  #connectedAt?: number;
  /** Why the current attempt is about to be abandoned; classified in `#loop`. */
  #dropReason?: ReconnectReason;

  /** Callers waiting for the next connection, released together. */
  readonly #waiters = new Set<() => void>();

  readonly #listeners = new Map<string, Set<EventListener>>();
  readonly #reconnectListeners = new Set<ReconnectListener>();

  constructor(
    upstream: UpstreamProcess,
    // Retained for constructor stability (`new EventHub(upstream, config, log,
    // metrics)`); the hub takes every timing knob from `EventHubOptions` today.
    _config: Config,
    log: Logger,
    metrics: Metrics,
    options: EventHubOptions = {},
  ) {
    this.#upstream = upstream;
    this.#log = log;
    this.#metrics = metrics;
    this.#idleTimeoutMs = options.idleTimeoutMs ?? IDLE_READ_TIMEOUT_MS;
  }

  get connected(): boolean {
    return this.#connected;
  }

  /**
   * True once `start()` has begun the connection loop.
   *
   * `/ready` only gates on the event stream while the hub is expected to be
   * connected: a gateway whose process never started the hub (the unit-test
   * harness, for example) must not be permanently unready.
   */
  get started(): boolean {
    return this.#running;
  }

  /** Current reconnect backoff; exposed so tests can pin the churn floor. */
  get reconnectDelayMs(): number {
    return this.#reconnectDelayMs;
  }

  /**
   * Monotonic connection-loop generation.
   *
   * `stop()` retires the running loop by bumping this, so the counter makes the
   * "two loops consuming the same stream" class directly observable from
   * `/admin/status` instead of only through debug logs.
   */
  get generation(): number {
    return this.#generation;
  }

  /** Start the background subscription. Idempotent. */
  start(): void {
    if (this.#running) return;
    this.#running = true;
    const generation = this.#generation;
    void this.#loop(generation);
  }

  async stop(): Promise<void> {
    this.#running = false;
    // Invalidate the current loop *before* aborting: a loop parked in the
    // reconnect delay would otherwise wake up after a later `start()`, still see
    // `#running === true` and reconnect next to the loop that replaced it.
    this.#generation += 1;
    this.#controller?.abort();
    this.#controller = undefined;
    this.#connected = false;
    // The next start begins at the documented floor: an accumulated delay from
    // a flapping upstream used to survive `stop()`, so the first turn after a
    // restart waited it instead of 250 ms.
    this.#reconnectDelayMs = INITIAL_RECONNECT_DELAY_MS;
    // The gauge is zeroed here as well: `#loop`'s `finally` only observes the
    // transition while `#connected` is still true, and `stop()` clears it first,
    // so after a shutdown the exposition used to keep reporting 1.
    this.#metrics.eventStream.set(0);
    // Nobody is going to be connected any more: release every waiter instead of
    // leaving them to time out.
    this.#notifyWaiters();
  }

  /** Resolve once the stream is established, or after `timeoutMs`. */
  async ensureConnected(timeoutMs = 5_000): Promise<boolean> {
    this.start();
    if (this.#connected) return true;
    await new Promise<void>((resolve) => {
      // Several completions can wait for the same connection; every waiter must
      // be released, not just the most recent one.
      const wait = (): void => {
        clearTimeout(timer);
        this.#waiters.delete(wait);
        resolve();
      };
      const timer = setTimeout(wait, timeoutMs);
      this.#waiters.add(wait);
    });
    return this.#connected;
  }

  /**
   * Register a listener for events belonging to `sessionId`.
   * Returns an unsubscribe function.
   */
  subscribe(sessionId: string, listener: EventListener): () => void {
    let set = this.#listeners.get(sessionId);
    if (!set) {
      set = new Set();
      this.#listeners.set(sessionId, set);
    }
    set.add(listener);
    return () => {
      const current = this.#listeners.get(sessionId);
      if (!current) return;
      current.delete(listener);
      if (current.size === 0) this.#listeners.delete(sessionId);
    };
  }

  onReconnect(listener: ReconnectListener): () => void {
    this.#reconnectListeners.add(listener);
    return () => this.#reconnectListeners.delete(listener);
  }

  async #loop(generation: number): Promise<void> {
    while (this.#isCurrentLoop(generation)) {
      this.#dropReason = undefined;
      try {
        await this.#connectOnce(generation);
      } catch (error) {
        if (!this.#isCurrentLoop(generation)) return;
        this.#log.debug({ err: error instanceof Error ? error.message : String(error) }, "event stream ended");
      }
      // A `stop()` replaced this loop while it was parked: never reconnect next
      // to the new one, and never touch shared state on its behalf.
      if (!this.#isCurrentLoop(generation)) return;
      this.#recordDisconnect();
      await delay(this.#reconnectDelayMs);
      if (!this.#isCurrentLoop(generation)) return;
      if (this.#reconnectDelayMs < MAX_RECONNECT_DELAY_MS) {
        // Clamped: doubling only below the cap turned 4_000 into 8_000, above
        // the documented `MAX_RECONNECT_DELAY_MS`.
        this.#reconnectDelayMs = Math.min(this.#reconnectDelayMs * 2, MAX_RECONNECT_DELAY_MS);
      }
    }
  }

  /** Whether `generation` still owns the hub; `stop()` retires it. */
  #isCurrentLoop(generation: number): boolean {
    return this.#running && this.#generation === generation;
  }

  /** Book-keeping for a connection that just ended, run only by the live loop. */
  #recordDisconnect(): void {
    const wasConnected = this.#connected;
    const connectedAt = this.#connectedAt;
    const reason = this.#dropReason ?? "ended";
    this.#connected = false;
    this.#connectedAt = undefined;
    // Every ended attempt is a reconnect trigger, including one that never
    // reached `server.connected`. Incrementing only after a live connection made
    // the documented `reason="rejected"` series permanently empty, so a hub the
    // upstream rejects with 401 was invisible except for the gauge.
    this.#metrics.eventStreamReconnects.inc({ reason });
    if (!wasConnected) return;
    this.#metrics.eventStream.set(0);
    for (const listener of this.#reconnectListeners) {
      try {
        listener();
      } catch {
        /* listener errors must not kill the hub */
      }
    }
    // A connection that survived long enough to prove it works resets the
    // backoff; a flapping one keeps doubling it.
    const lifetime = connectedAt === undefined ? 0 : Date.now() - connectedAt;
    if (lifetime >= HEALTHY_CONNECTION_MS) this.#reconnectDelayMs = INITIAL_RECONNECT_DELAY_MS;
  }

  async #connectOnce(generation: number): Promise<void> {
    const endpoint = await this.#upstream.resolve();
    if (!this.#isCurrentLoop(generation)) return;
    const controller = new AbortController();
    this.#controller = controller;
    try {
      // The idle watchdog only wraps `reader.read()`, i.e. it is reached after the
      // response head. A server that accepts the connection and never writes the
      // head would park this `await` for undici's ~300 s header timeout, during
      // which the hub is not connected and every turn fails with
      // `503 event_stream_unavailable`. Bound the connect phase only.
      //
      // `AbortSignal.timeout()` cannot be disarmed and undici keeps the signal on
      // the response body, so attaching it to `fetch` used to abort a healthy
      // stream one `idleTimeoutMs` after it opened. The timer aborts the same
      // controller `stop()` uses and is cleared as soon as the head arrives.
      let connectTimedOut = false;
      const connectTimer = setTimeout(() => {
        connectTimedOut = true;
        controller.abort();
      }, this.#idleTimeoutMs);
      // The watchdog must not keep the process alive on its own.
      connectTimer.unref?.();

      let response: Response;
      try {
        response = await fetch(`${endpoint.url}/api/event`, {
          headers: { ...authHeaders(endpoint.password), accept: "text/event-stream", "cache-control": "no-cache" },
          signal: controller.signal,
        });
      } catch (error) {
        if (connectTimedOut) {
          // The connect timer *is* the idle watchdog (it bounds a server that
          // accepts the socket and never writes the head), so the documented
          // `reason="idle"` series must count it. Leaving `#dropReason` unset
          // classified it as `"ended"`, which is defined as "the stream ended",
          // and an upstream that never answers was invisible to an operator
          // filtering the idle series.
          if (this.#isCurrentLoop(generation)) this.#dropReason = "idle";
          throw new Error(`event stream connect timed out after ${this.#idleTimeoutMs} ms`);
        }
        throw error;
      } finally {
        // The head arrived (or the attempt failed): reading is bounded per chunk
        // by `withIdleDeadline()` from here on, so the connect deadline must
        // never fire again.
        clearTimeout(connectTimer);
      }

      if (!this.#isCurrentLoop(generation)) {
        // A `stop()` (or a stop+start) retired this loop while the head was in
        // flight: release the body instead of leaving an unread SSE connection.
        await response.body?.cancel().catch(() => undefined);
        return;
      }

      if (!response.ok || !response.body) {
        this.#dropReason = "rejected";
        // Undici keeps the socket until the body is consumed or cancelled. An
        // upstream that answers 401/500 to `/api/event` is reconnected to
        // forever, so an unread body per attempt exhausted the descriptor table.
        await response.body?.cancel().catch(() => undefined);
        throw new Error(`event stream rejected with status ${response.status}`);
      }

      this.#log.debug({ url: endpoint.url }, "event stream connected");

      const reader = response.body.getReader();
      // `decoder` and `buffer` are locals of this method ON PURPOSE: they hold
      // half-received frame state, which must never survive into the next
      // connection. Hoisting them would let a truncated frame from the previous
      // connection prefix the first frame of the new one.
      const decoder = new TextDecoder();
      let buffer = "";

      // One watchdog timer for the whole attempt, refreshed before every read
      // instead of a `Promise.race` per chunk. The race allocated two promises and
      // a timer per chunk, which measured 13.35 us/frame on a stream that flushes
      // one frame per TCP segment against 1.07 us/frame when frames are batched.
      // `refresh()` reuses the same timer, so a read costs no allocation at all.
      let idleExpired = false;
      const idleTimer = setTimeout(() => {
        idleExpired = true;
        // `cancel()` settles the pending `read()` immediately instead of leaving
        // it parked on a socket that will never produce a byte.
        void reader.cancel().catch(() => undefined);
      }, this.#idleTimeoutMs);
      idleTimer.unref?.();

      try {
        while (this.#isCurrentLoop(generation)) {
          // A socket that is half-open after the upstream died never rejects
          // `read()`, so each read is bounded by the idle watchdog: on expiry the
          // stream fails and `#loop` reconnects instead of hanging forever.
          idleExpired = false;
          idleTimer.refresh();
          const chunk = await reader.read();
          if (idleExpired) throw new IdleReadTimeoutError(`event stream idle for ${this.#idleTimeoutMs} ms`);
          if (chunk.done) {
            this.#dropReason = "ended";
            break;
          }
          buffer += decoder.decode(chunk.value, { stream: true });

          let boundary = findBoundary(buffer);
          while (boundary !== -1) {
            const frame = buffer.slice(0, boundary.index);
            buffer = buffer.slice(boundary.index + boundary.length);
            this.#handleFrame(frame);
            boundary = findBoundary(buffer);
          }

          if (buffer.length > MAX_FRAME_BUFFER_BYTES) {
            // No blank line in over a megabyte: the partial frame is unusable, and
            // keeping it would grow without bound while every chunk rescans it.
            // Drop it and start the next frame from a clean buffer.
            this.#metrics.eventFramesDropped.inc({ reason: "malformed" });
            this.#log.debug({ bytes: buffer.length }, "dropping oversized event frame");
            buffer = "";
            // Discard the bytes of a split UTF-8 code point that belong to the
            // dropped frame, so they cannot prefix the next one.
            decoder.decode();
          }
        }
      } catch (error) {
        // Only the idle watchdog may be reported as "idle". A read can also reject
        // because the transport failed, and mislabelling that a missed heartbeat
        // hid the real trigger in the reconnect metric; anything else is the
        // stream ending, which still reconnects through `#loop`.
        if (this.#isCurrentLoop(generation)) {
          this.#dropReason = error instanceof IdleReadTimeoutError ? "idle" : "ended";
        }
        throw error;
      } finally {
        clearTimeout(idleTimer);
        // Release the response body on every exit path; without this a stop() or
        // a reconnect leaks one upstream SSE consumer.
        await reader.cancel().catch(() => undefined);
      }
    } finally {
      // Only the live attempt may drop the reference: a stale loop must not
      // disarm the controller of the loop that replaced it.
      if (this.#controller === controller) this.#controller = undefined;
    }
  }

  /** Release every caller waiting for a connection. */
  #notifyWaiters(): void {
    const waiters = [...this.#waiters];
    this.#waiters.clear();
    for (const wake of waiters) wake();
  }

  #handleFrame(frame: string): void {
    if (frame.length === 0) return;
    const dataLines: string[] = [];
    let eventName: string | undefined;

    for (const rawLine of frame.split(/\r?\n/)) {
      if (rawLine.startsWith(":")) continue; // heartbeat / comment
      const separator = rawLine.indexOf(":");
      if (separator === -1) continue;
      const field = rawLine.slice(0, separator);
      const value = rawLine.slice(separator + 1).replace(/^ /, "");
      if (field === "data") dataLines.push(value);
      else if (field === "event") eventName = value;
    }

    if (dataLines.length === 0) return;

    let value: unknown;
    try {
      value = JSON.parse(dataLines.join("\n"));
    } catch {
      this.#metrics.eventFramesDropped.inc({ reason: "malformed" });
      this.#log.debug({ frame: frame.slice(0, 200) }, "ignoring malformed event frame");
      return;
    }

    // `JSON.parse` succeeds for `null`, a bare string/number and an array. Those
    // used to reach `parsed.type` below: on `null` the property read threw a
    // TypeError that escaped `#handleFrame` into the read loop, tore down the
    // shared stream (failing every in-flight completion with
    // `event_stream_lost`), dropped every frame queued behind it and was not
    // counted as malformed. Only a JSON object can be a frame.
    if (typeof value !== "object" || value === null || Array.isArray(value)) {
      this.#metrics.eventFramesDropped.inc({ reason: "malformed" });
      this.#log.debug({ frame: frame.slice(0, 200) }, "ignoring malformed event frame");
      return;
    }

    const parsed = value as OpencodeEvent;
    if (!parsed.type && eventName) parsed.type = eventName;
    if (!parsed.type) return;

    if (parsed.type === "server.connected") {
      this.#connected = true;
      this.#connectedAt = Date.now();
      this.#metrics.eventStream.set(1);
      this.#notifyWaiters();
      return;
    }

    const sessionId = sessionIdOf(parsed);
    if (!sessionId) {
      this.#metrics.eventFramesDropped.inc({ reason: "no_session" });
      return;
    }
    const listeners = this.#listeners.get(sessionId);
    if (!listeners || listeners.size === 0) {
      this.#metrics.eventFramesDropped.inc({ reason: "no_subscriber" });
      return;
    }
    for (const listener of listeners) {
      try {
        listener(parsed);
      } catch (error) {
        this.#log.warn({ err: error instanceof Error ? error.message : String(error) }, "event listener failed");
      }
    }
  }
}

function sessionIdOf(event: OpencodeEvent): string | undefined {
  const data = event.data as Record<string, unknown> | undefined;
  const id = data?.["sessionID"];
  return typeof id === "string" ? id : undefined;
}

function findBoundary(buffer: string): { index: number; length: number } | -1 {
  const lf = buffer.indexOf("\n\n");
  const crlf = buffer.indexOf("\r\n\r\n");
  if (lf === -1 && crlf === -1) return -1;
  if (lf === -1) return { index: crlf, length: 4 };
  if (crlf === -1) return { index: lf, length: 2 };
  return lf < crlf ? { index: lf, length: 2 } : { index: crlf, length: 4 };
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => {
    // The backoff timer must not keep the process alive after `stop()`.
    setTimeout(resolve, ms).unref?.();
  });
}

/**
 * Rejection raised by the idle watchdog alone.
 *
 * The read loop classifies the reconnect reason from the rejection type: every
 * rejection used to be reported as `"idle"`, which hid a transport failure behind
 * a missed heartbeat. A plain `Error` is indistinguishable from anything else
 * `read()` can reject with.
 */
class IdleReadTimeoutError extends Error {}

