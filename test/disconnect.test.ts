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
import { SseWriter } from "../src/http/sse.js";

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

/** Minimal `ServerResponse` double: backpressure is controlled by `full`. */
class FakeRawResponse extends EventEmitter {
  readonly written: string[] = [];
  full = false;
  headWritten = false;
  ended = false;

  write(chunk: string): boolean {
    this.written.push(chunk);
    return !this.full;
  }

  writeHead(..._args: unknown[]): void {
    this.headWritten = true;
  }

  flushHeaders(): void {
    /* no-op */
  }

  end(): void {
    this.ended = true;
  }
}

function writerWith(raw: FakeRawResponse, drainTimeoutMs = 5_000): SseWriter {
  const reply = {
    raw,
    getHeaders: () => ({}),
    hijack: () => undefined,
  } as unknown as FastifyReply;
  return new SseWriter(reply, { heartbeatMs: 0, drainTimeoutMs });
}

describe("SseWriter backpressure and liveness (A3)", () => {
  it("resolves immediately when the socket accepted the frame", async () => {
    const raw = new FakeRawResponse();
    const writer = writerWith(raw);
    writer.open();
    writer.send({ ok: true }, "message");

    let resolved = false;
    void writer.drain().then(() => {
      resolved = true;
    });
    await Promise.resolve();
    expect(resolved).toBe(true);
    expect(raw.written.join("")).toContain("event: message");
  });

  it("waits for the socket to drain once write() reports backpressure", async () => {
    const raw = new FakeRawResponse();
    raw.full = true;
    const writer = writerWith(raw);
    writer.open();
    writer.send("frame");

    let resolved = false;
    const drained = writer.drain().then(() => {
      resolved = true;
    });
    await Promise.resolve();
    await Promise.resolve();
    expect(resolved).toBe(false);

    raw.full = false;
    raw.emit("drain");
    await drained;
    expect(resolved).toBe(true);
  });

  it("releases the producer after the drain timeout instead of buffering forever", async () => {
    const raw = new FakeRawResponse();
    raw.full = true;
    const writer = writerWith(raw, 20);
    writer.open();
    writer.send("frame");

    const startedAt = Date.now();
    await writer.drain();
    expect(Date.now() - startedAt).toBeLessThan(1_000);
  });

  it("aborts closedSignal when the socket dies or the writer closes", () => {
    const raw = new FakeRawResponse();
    const writer = writerWith(raw);
    writer.open();
    expect(writer.closedSignal.aborted).toBe(false);

    raw.emit("close");
    expect(writer.closed).toBe(true);
    expect(writer.closedSignal.aborted).toBe(true);

    const second = new FakeRawResponse();
    const other = writerWith(second);
    other.open();
    other.close();
    expect(other.closedSignal.aborted).toBe(true);
  });

  it("drops frames written after the connection died", () => {
    const raw = new FakeRawResponse();
    const writer = writerWith(raw);
    writer.open();
    raw.emit("close");
    const before = raw.written.length;
    writer.send("late frame");
    expect(raw.written.length).toBe(before);
  });
});