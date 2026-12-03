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

export interface EventHubOptions {
  /** Override the idle-read watchdog; tests use a small value instead of waiting 45 s. */
  idleTimeoutMs?: number;
}

export class EventHub {
  readonly #upstream: UpstreamProcess;
  readonly #config: Config;
  readonly #log: Logger;
  readonly #metrics: Metrics;
  readonly #idleTimeoutMs: number;

  #controller?: AbortController;
  #running = false;
  #connected = false;
  #reconnectDelayMs = 250;

  /** Callers waiting for the next connection, released together. */
  readonly #waiters = new Set<() => void>();

  readonly #listeners = new Map<string, Set<EventListener>>();
  readonly #reconnectListeners = new Set<ReconnectListener>();

  constructor(
    upstream: UpstreamProcess,
    config: Config,
    log: Logger,
    metrics: Metrics,
    options: EventHubOptions = {},
  ) {
    this.#upstream = upstream;
    this.#config = config;
    this.#log = log;
    this.#metrics = metrics;
    this.#idleTimeoutMs = options.idleTimeoutMs ?? IDLE_READ_TIMEOUT_MS;
  }

  get connected(): boolean {
    return this.#connected;
  }

  /** Start the background subscription. Idempotent. */
  start(): void {
    if (this.#running) return;
    this.#running = true;
    void this.#loop();
  }

  async stop(): Promise<void> {
    this.#running = false;
    this.#controller?.abort();
    this.#controller = undefined;
    this.#connected = false;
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

  async #loop(): Promise<void> {
    while (this.#running) {
      try {
        await this.#connectOnce();
      } catch (error) {
        if (!this.#running) return;
        this.#log.debug({ err: error instanceof Error ? error.message : String(error) }, "event stream ended");
      } finally {
        const wasConnected = this.#connected;
        this.#connected = false;
        if (wasConnected) {
          this.#metrics.eventStream.set(0);
          for (const listener of this.#reconnectListeners) {
            try {
              listener();
            } catch {
              /* listener errors must not kill the hub */
            }
          }
        }
      }
      if (!this.#running) return;
      await delay(this.#reconnectDelayMs);
      this.#reconnectDelayMs = Math.min(this.#reconnectDelayMs * 2, 5_000);
    }
  }

  async #connectOnce(): Promise<void> {
    const endpoint = await this.#upstream.resolve();
    const controller = new AbortController();
    this.#controller = controller;

    try {
      const response = await fetch(`${endpoint.url}/api/event`, {
        headers: { ...authHeaders(endpoint.password), accept: "text/event-stream", "cache-control": "no-cache" },
        signal: controller.signal,
      });

      if (!response.ok || !response.body) {
        throw new Error(`event stream rejected with status ${response.status}`);
      }

      this.#log.debug({ url: endpoint.url }, "event stream connected");
      this.#reconnectDelayMs = 250;

      const reader = response.body.getReader();
      // `decoder` and `buffer` are locals of this method ON PURPOSE: they hold
      // half-received frame state, which must never survive into the next
      // connection. Hoisting them would let a truncated frame from the previous
      // connection prefix the first frame of the new one.
      const decoder = new TextDecoder();
      let buffer = "";

      try {
        while (this.#running) {
          // A socket that is half-open after the upstream died never rejects
          // `read()`, so each read is bounded by the idle watchdog: on expiry the
          // stream fails and `#loop` reconnects instead of hanging forever.
          const chunk = await withIdleDeadline(reader.read(), this.#idleTimeoutMs);
          if (chunk.done) break;
          buffer += decoder.decode(chunk.value, { stream: true });

          let boundary = findBoundary(buffer);
          while (boundary !== -1) {
            const frame = buffer.slice(0, boundary.index);
            buffer = buffer.slice(boundary.index + boundary.length);
            this.#handleFrame(frame);
            boundary = findBoundary(buffer);
          }
        }
      } finally {
        // Release the response body on every exit path; without this a stop() or a
        // reconnect leaks one upstream SSE consumer.
        await reader.cancel().catch(() => undefined);
      }
    } finally {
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

    let parsed: OpencodeEvent;
    try {
      parsed = JSON.parse(dataLines.join("\n")) as OpencodeEvent;
    } catch {
      this.#log.debug({ frame: frame.slice(0, 200) }, "ignoring malformed event frame");
      return;
    }

    if (!parsed.type && eventName) parsed.type = eventName;
    if (!parsed.type) return;

    if (parsed.type === "server.connected") {
      this.#connected = true;
      this.#metrics.eventStream.set(1);
      this.#notifyWaiters();
      return;
    }

    const sessionId = sessionIdOf(parsed);
    if (!sessionId) return;
    const listeners = this.#listeners.get(sessionId);
    if (!listeners || listeners.size === 0) return;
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

/** Reject when `read` has not settled within `idleTimeoutMs`. */
async function withIdleDeadline<T>(read: Promise<T>, idleTimeoutMs: number): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const deadline = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`event stream idle for ${idleTimeoutMs} ms`)), idleTimeoutMs);
  });
  // The watchdog can win the race while the read is still pending; `cancel()`
  // settles it later, so make sure that cannot become an unhandled rejection.
  void read.catch(() => undefined);
  try {
    return await Promise.race([read, deadline]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}
