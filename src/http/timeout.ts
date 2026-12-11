/**
 * Per-request socket timeouts.
 *
 * Two separate bounds exist, because they cover different phases:
 *
 * 1. `armBodyDeadline` — armed in the earliest `onRequest` hook, i.e. before
 *    Fastify reads the request body, and cleared as soon as the body has been
 *    parsed. It bounds *body receipt*: without it a caller can open a connection
 *    and dribble a body forever (an idle socket timer never fires while bytes
 *    keep arriving) while the gateway buffers up to `bodyLimitBytes` per
 *    connection. It must be armed before the authenticator: Fastify runs
 *    `preParsing` only while no earlier hook has ended the request, so a
 *    deadline armed there never protects a request rejected with a `401`.
 * 2. `applyRequestTimeout` — applied in `preHandler`, i.e. after the body is
 *    known, and only for buffered requests. A buffered completion may not hold
 *    a connection (and an upstream turn) forever, while an SSE response must
 *    never be cut off by it.
 */
import { setTimeout as setTimer } from "node:timers";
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
 * answers). Buffered requests share that same upstream budget, so once the body
 * has been received a caller cannot park a connection indefinitely. Receiving
 * the body itself is bounded separately by `OPENCODE_BODY_TIMEOUT_MS`; see
 * `armBodyDeadline`.
 */
export function requestTimeoutFor(config: Pick<Config, "upstreamRequestTimeoutMs">, body: unknown): number {
  return isStreamingBody(body) ? 0 : config.upstreamRequestTimeoutMs;
}

/** Live body-receipt deadlines, keyed by request so nothing else can be cancelled. */
const bodyDeadlines = new WeakMap<FastifyRequest, ReturnType<typeof setTimer>>();

/** Cancel the body-receipt deadline armed for `request`, if any. */
export function clearBodyDeadline(request: FastifyRequest): void {
  const timer = bodyDeadlines.get(request);
  if (timer === undefined) return;
  bodyDeadlines.delete(request);
  clearTimeout(timer);
}

/**
 * Bound how long one client may take to deliver its request body.
 *
 * The deadline is wall-clock, not idle: a caller that keeps sending bytes is
 * still cut off once the budget is spent, which is exactly the dribble case an
 * idle socket timer cannot catch. On expiry the raw socket is destroyed, so the
 * buffered body is released with it.
 *
 * It must never outlive body receipt: `clearBodyDeadline` is called at the start
 * of the `preHandler` hook (the body is complete by then) and again when
 * `reply.raw` closes, so a long `stream: true` completion — whose body was
 * received in milliseconds — is never destroyed by this deadline.
 *
 * The close hook keeps the deadline only when the body never arrived in full. A
 * request the authenticator rejected still has its response `close` while the
 * client is dribbling the body, and that is exactly the connection this bound
 * exists to reclaim; a request whose `IncomingMessage` is already `complete` has
 * a deadline that is irrelevant from here on either way. Because the connection
 * survives such a rejection (Node dumps the unread remainder), the timer checks
 * completeness again before destroying the socket.
 *
 * The timer is `unref`'d, so a pending deadline never keeps the process alive.
 */
export function armBodyDeadline(
  request: FastifyRequest,
  reply: FastifyReply,
  config: Pick<Config, "bodyTimeoutMs">,
): void {
  if (config.bodyTimeoutMs <= 0) return;

  // Already armed for this request: re-arming would clear the timer, install a
  // fresh full budget and add a second `close` listener, so a path that calls this
  // twice (the first `onRequest` hook and `frameworkErrors`) silently extended the
  // documented "a caller cannot dribble a body forever" bound.
  if (bodyDeadlines.has(request)) return;

  const timer = setTimer(() => {
    bodyDeadlines.delete(request);
    // The body may have finished after this deadline was kept alive for a
    // rejected request's dribble: Node dumps the unread remainder and keeps the
    // connection, so the same socket can be serving a healthy long response by
    // the time the timer fires. Destroying it then would cut that response off.
    if (request.raw.complete !== false) return;
    const socket = request.raw.socket;
    // A stalled body is a protocol violation; the client gets a reset socket
    // rather than a response, exactly as with `requestTimeout`.
    socket?.destroy();
  }, config.bodyTimeoutMs);
  timer.unref();
  bodyDeadlines.set(request, timer);

  reply.raw.once("close", () => {
    // `complete` is false while the request body is still arriving. Disarming
    // here would hand the dribbler back the connection it never finished: the
    // response is already sent, so nothing else would ever release it.
    if (request.raw.complete === false) return;
    clearBodyDeadline(request);
  });
}

/**
 * Apply the per-request timeout to the underlying socket.
 *
 * The bound has to be attached to the socket. `IncomingMessage#setTimeout(ms, cb)`
 * registers the callback on the *message*, and Node only forwards a socket
 * `timeout` event to the message while the request is still incomplete
 * (`!req.complete`); a buffered completion already has its body, so that callback
 * never ran and only Node's internal fallback reclaimed the socket instead of the
 * gateway's own bound. `socket.setTimeout(ms, cb)` puts the timer and its
 * callback on the object the timeout actually fires on. Both calls are guarded,
 * because test doubles may implement neither.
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
  if (typeof socket?.setTimeout === "function") {
    socket.setTimeout(timeoutMs, onTimeout);
  } else {
    raw.setTimeout(timeoutMs, onTimeout);
  }
  // `socket.setTimeout(ms, cb)` registers a one-shot `timeout` listener on the
  // socket; drop it when the response ends so a keep-alive connection cannot
  // accumulate one per request.
  reply.raw.once("close", () => {
    socket?.off("timeout", onTimeout);
  });
}