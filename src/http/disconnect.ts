/**
 * Cancellation signal for one inbound request.
 *
 * Every surface aborts the upstream turn when the caller goes away, but
 * `IncomingMessage` "close" is **not** a disconnect signal on Node >= 16: it
 * fires as soon as the request body has been consumed, which Fastify does before
 * the route handler runs. A listener attached there therefore either misses the
 * disconnect completely or aborts a healthy request, depending on when the body
 * happened to be parsed.
 *
 * The response is the reliable source. Its "close" fires on a premature client
 * disconnect (`writableFinished` is still false) and on a completed response
 * (ignored), and the underlying socket "close" is used as a second signal for
 * the same condition.
 */
import type { FastifyReply, FastifyRequest } from "fastify";

export interface DisconnectSignal {
  signal: AbortSignal;
  /** Remove the listeners attached to the request/reply. */
  dispose: () => void;
}

export function createDisconnectSignal(request: FastifyRequest, reply: FastifyReply): DisconnectSignal {
  const controller = new AbortController();
  const socket = request.raw.socket;

  if (socket?.destroyed === true || reply.raw.destroyed) {
    controller.abort();
  }

  const onClose = (): void => {
    // A response that finished normally also closes its socket; only an
    // unfinished response means the caller went away.
    if (!reply.raw.writableFinished) controller.abort();
  };

  socket?.on("close", onClose);
  reply.raw.on("close", onClose);

  return {
    signal: controller.signal,
    dispose: () => {
      socket?.off("close", onClose);
      reply.raw.off("close", onClose);
    },
  };
}
