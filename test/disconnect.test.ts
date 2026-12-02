/**
 * Client-disconnect detection.
 *
 * `IncomingMessage` "close" fires when the request body has been consumed, not
 * when the caller goes away, so the surfaces must listen on the response. These
 * tests pin that contract down without opening a socket.
 */
import { EventEmitter } from "node:events";
import { describe, expect, it } from "vitest";
import type { FastifyReply, FastifyRequest } from "fastify";
import { createDisconnectSignal } from "../src/http/disconnect.js";

interface Fixture {
  request: FastifyRequest;
  reply: FastifyReply;
  requestEvents: EventEmitter;
  replyEvents: EventEmitter;
  socketEvents: EventEmitter;
  setFinished: (value: boolean) => void;
}

function fixture(): Fixture {
  const requestEvents = new EventEmitter() as EventEmitter & { socket: EventEmitter };
  const socketEvents = new EventEmitter();
  requestEvents.socket = socketEvents;
  const replyEvents = new EventEmitter() as EventEmitter & { writableFinished: boolean; destroyed: boolean };
  replyEvents.writableFinished = false;
  replyEvents.destroyed = false;

  return {
    request: { raw: requestEvents } as unknown as FastifyRequest,
    reply: { raw: replyEvents } as unknown as FastifyReply,
    requestEvents,
    replyEvents,
    socketEvents,
    setFinished: (value) => {
      replyEvents.writableFinished = value;
    },
  };
}

describe("createDisconnectSignal", () => {
  it("ignores the request-stream close that Node emits once the body is consumed", () => {
    const f = fixture();
    const { signal, dispose } = createDisconnectSignal(f.request, f.reply);

    // Node >= 16 emits this as soon as Fastify has parsed the body, which is
    // before the route handler runs: treating it as a disconnect would abort
    // every healthy request (or, worse, silently never fire at all).
    f.requestEvents.emit("close");
    expect(signal.aborted).toBe(false);
    dispose();
  });

  it("aborts when the response closes before it finished", () => {
    const f = fixture();
    const { signal, dispose } = createDisconnectSignal(f.request, f.reply);

    f.replyEvents.emit("close");
    expect(signal.aborted).toBe(true);
    dispose();
  });

  it("does not abort when the response finished normally", () => {
    const f = fixture();
    const { signal, dispose } = createDisconnectSignal(f.request, f.reply);

    f.setFinished(true);
    f.replyEvents.emit("close");
    f.socketEvents.emit("close");
    expect(signal.aborted).toBe(false);
    dispose();
  });

  it("aborts when the socket closes during an unfinished response", () => {
    const f = fixture();
    const { signal, dispose } = createDisconnectSignal(f.request, f.reply);

    f.socketEvents.emit("close");
    expect(signal.aborted).toBe(true);
    dispose();
  });

  it("stops listening after dispose", () => {
    const f = fixture();
    const { signal, dispose } = createDisconnectSignal(f.request, f.reply);
    dispose();

    f.replyEvents.emit("close");
    f.socketEvents.emit("close");
    expect(signal.aborted).toBe(false);
  });
});