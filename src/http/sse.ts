/**
 * Minimal server-sent-event writer.
 *
 * Routed through `reply.hijack()` so the response is written directly to the
 * socket: every surface needs full control over framing, flushing and
 * keep-alives, which Fastify's serialisers would otherwise interfere with.
 */
import type { FastifyReply } from "fastify";

export interface SseWriterOptions {
  /** Emit a comment frame every N ms to defeat idle proxies. Default 15000. */
  heartbeatMs?: number;
  /** Extra response headers. */
  headers?: Record<string, string>;
  onClose?: () => void;
}

export class SseWriter {
  readonly #reply: FastifyReply;
  readonly #options: SseWriterOptions;
  #heartbeat?: NodeJS.Timeout;
  #closed = false;

  constructor(reply: FastifyReply, options: SseWriterOptions = {}) {
    this.#reply = reply;
    this.#options = options;
  }

  get closed(): boolean {
    return this.#closed;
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

  /** Write a `data:` frame, optionally with a named event. */
  send(data: string | object, event?: string): void {
    if (this.#closed) return;
    const payload = typeof data === "string" ? data : JSON.stringify(data);
    let frame = "";
    if (event) frame += `event: ${event}\n`;
    for (const line of payload.split("\n")) frame += `data: ${line}\n`;
    frame += "\n";
    this.#write(frame);
  }

  /** Write a comment frame (used for keep-alives). */
  comment(text: string): void {
    if (this.#closed) return;
    this.#write(`: ${text}\n\n`);
  }

  /** Terminate the stream. */
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#heartbeat) clearInterval(this.#heartbeat);
    this.#heartbeat = undefined;
    try {
      this.#reply.raw.end();
    } catch {
      /* socket already gone */
    }
    this.#options.onClose?.();
  }

  #write(chunk: string): void {
    try {
      this.#reply.raw.write(chunk);
    } catch {
      this.#handleClose();
    }
  }

  #handleClose(): void {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#heartbeat) clearInterval(this.#heartbeat);
    this.#heartbeat = undefined;
    this.#options.onClose?.();
  }
}
