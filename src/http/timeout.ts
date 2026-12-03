/**
 * Per-request socket timeout.
 *
 * Fastify has no route-level `requestTimeout`, so the server-level option stays
 * `0` and the bound is applied per request once the body is known: a buffered
 * completion may not hold a connection (and an upstream turn) forever, while an
 * SSE response must never be cut off by it.
 */
import type { FastifyReply, FastifyRequest } from "fastify";
import type { Config } from "../config.js";

/**
 * True when the parsed request body asks for a streamed response.
 *
 * Every completion surface uses the same field (`stream: true`); a body without
 * it is buffered.
 */
export function isStreamingBody(body: unknown): boolean {
  if (typeof body !== "object" || body === null || Array.isArray(body)) return false;
  return (body as { stream?: unknown }).stream === true;
}

/**
 * Socket timeout for one request, in milliseconds; `0` means "no timeout".
 *
 * Streamed requests are unbounded (the upstream turn has its own
 * `OPENCODE_REQUEST_TIMEOUT_MS` budget and the SSE stream must survive long
 * answers). Buffered requests share that same upstream budget, so a caller
 * cannot park a connection indefinitely.
 */
export function requestTimeoutFor(config: Pick<Config, "upstreamRequestTimeoutMs">, body: unknown): number {
  return isStreamingBody(body) ? 0 : config.upstreamRequestTimeoutMs;
}

/**
 * Apply the per-request timeout to the underlying socket.
 *
 * The raw socket is the only place Node exposes this; `IncomingMessage#setTimeout`
 * is absent on test doubles, so the call is guarded.
 */
export function applyRequestTimeout(
  request: FastifyRequest,
  reply: FastifyReply,
  config: Pick<Config, "upstreamRequestTimeoutMs">,
): void {
  const raw = request.raw;
  if (typeof raw.setTimeout !== "function") return;
  const timeoutMs = requestTimeoutFor(config, request.body);
  if (timeoutMs <= 0) {
    raw.setTimeout(0);
    return;
  }

  const socket = raw.socket;
  const onTimeout = (): void => {
    raw.destroy();
  };
  raw.setTimeout(timeoutMs, onTimeout);
  // `IncomingMessage#setTimeout(ms, cb)` registers a one-shot `timeout` listener
  // on the socket; drop it when the response ends so a keep-alive connection
  // cannot accumulate one per request.
  reply.raw.once("close", () => {
    socket?.off("timeout", onTimeout);
  });
}