/**
 * Client-disconnect detection.
 *
 * `IncomingMessage` "close" fires when the request body has been consumed, not
 * when the caller goes away, so the surfaces must listen on the response. These
 * tests pin that contract down without opening a socket.
 */
import { EventEmitter } from "node:events";
import { afterEach, describe, expect, it, vi } from "vitest";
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
  /** Headers passed to `writeHead()`, for the framing contract. */
  head?: Record<string, unknown>;
  ended = false;
  destroyed = false;

  write(chunk: string): boolean {
    this.written.push(chunk);
    return !this.full;
  }

  writeHead(...args: unknown[]): void {
    this.headWritten = true;
    this.head = args.find((value) => typeof value === "object" && value !== null) as
      | Record<string, unknown>
      | undefined;
  }

  flushHeaders(): void {
    /* no-op */
  }

  end(): void {
    this.ended = true;
  }

  destroy(): void {
    this.destroyed = true;
  }
}

function writerWith(raw: FakeRawResponse, drainTimeoutMs = 5_000, heartbeatMs = 0): SseWriter {
  const reply = {
    raw,
    getHeaders: () => ({}),
    hijack: () => undefined,
  } as unknown as FastifyReply;
  return new SseWriter(reply, { heartbeatMs, drainTimeoutMs });
}

describe("SseWriter backpressure and liveness (A3)", () => {
  afterEach(() => {
    // The stalled-stream cases use fake timers so a 5 s deadline can be reached
    // synchronously; never leak a fake clock into the next test.
    vi.useRealTimers();
  });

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

  it("writes the documented SSE head", () => {
    const raw = new FakeRawResponse();
    const writer = writerWith(raw, 5_000, 0);
    writer.open();

    // The framing contract: a proxy must not buffer or transform the stream, and
    // the client must not cache it.
    expect(raw.head).toMatchObject({
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      connection: "keep-alive",
      "x-accel-buffering": "no",
    });
    writer.close();
  });

  it("emits the documented keep-alive heartbeat", async () => {
    vi.useFakeTimers();
    const raw = new FakeRawResponse();
    const writer = writerWith(raw, 5_000, 15_000);
    writer.open();

    expect(raw.written.some((chunk) => chunk.startsWith(":"))).toBe(false);
    await vi.advanceTimersByTimeAsync(15_000);
    // A comment frame keeps an idle connection alive through a proxy.
    expect(raw.written.some((chunk) => chunk.startsWith(": keep-alive"))).toBe(true);
    writer.close();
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

  it("marks the writer stalled once the drain deadline expires", async () => {
    vi.useFakeTimers();
    const raw = new FakeRawResponse();
    raw.full = true;
    const writer = writerWith(raw, 5_000);
    writer.open();
    writer.send("frame");

    expect(writer.stalled).toBe(false);
    await vi.advanceTimersByTimeAsync(5_000);

    // Pre-fix the timeout released the producer without recording the outcome,
    // so the next frame started another 5 s deadline on a socket that was still
    // full and the write queue grew for the rest of the turn.
    expect(writer.stalled).toBe(true);
  });

  it("stops writing and aborts closedSignal when the drain deadline expires", async () => {
    vi.useFakeTimers();
    const raw = new FakeRawResponse();
    raw.full = true;
    const writer = writerWith(raw, 1_000);
    writer.open();

    writer.send("first");
    // One write was attempted; every later frame must be dropped, because from
    // the producer's point of view the reader is gone.
    expect(raw.written).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1_000);
    expect(writer.stalled).toBe(true);
    writer.send("second");
    writer.send("third");

    expect(raw.written).toHaveLength(1);
    expect(writer.closed).toBe(true);
    expect(writer.closedSignal.aborted).toBe(true);
  });

  it("destroys the socket when the drain deadline expires", async () => {
    vi.useFakeTimers();
    const raw = new FakeRawResponse();
    raw.full = true;
    const writer = writerWith(raw, 1_000);
    writer.open();
    writer.send("frame");

    expect(raw.destroyed).toBe(false);
    await vi.advanceTimersByTimeAsync(1_000);

    // A socket that has not drained inside the deadline is dead: without the
    // destroy it stays parked for the life of the process, and the client
    // disconnect signal never fires, so the upstream turn runs on for a reader
    // that is gone.
    expect(raw.destroyed).toBe(true);
  });

  it("never writes a heartbeat into a socket whose drain deadline expired", async () => {
    vi.useFakeTimers();
    const raw = new FakeRawResponse();
    raw.full = true;
    // The heartbeat period is longer than the drain deadline, so the first
    // heartbeat would land while the socket is still backed up.
    const writer = writerWith(raw, 1_000, 2_000);
    writer.open();
    writer.send("frame");
    expect(raw.written).toHaveLength(1);

    await vi.advanceTimersByTimeAsync(10_000);

    // Pre-fix each heartbeat went straight to `raw.write()`, adding a frame to a
    // queue that only grows.
    expect(raw.written.some((chunk) => chunk.startsWith(":"))).toBe(false);
    expect(raw.written).toHaveLength(1);
  });

  it("keeps streaming after a backpressured write that drains in time", async () => {
    vi.useFakeTimers();
    const raw = new FakeRawResponse();
    raw.full = true;
    const writer = writerWith(raw, 5_000);

    writer.open();
    writer.send("one");
    expect(writer.stalled).toBe(false);

    raw.full = false;
    raw.emit("drain");
    await vi.advanceTimersByTimeAsync(10_000);

    // A healthy connection must be unaffected: no stall state, and the next
    // frames still reach the socket.
    expect(writer.stalled).toBe(false);
    writer.send("two");
    expect(raw.written).toEqual(expect.arrayContaining([expect.stringContaining("one")]));
    expect(raw.written).toHaveLength(2);
  });
});