import http from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { createLogger } from "../src/logger.js";
import { createMetrics, type Metrics } from "../src/metrics/registry.js";
import { EventHub } from "../src/upstream/events.js";
import type { UpstreamProcess } from "../src/upstream/process.js";
import type { OpencodeEvent } from "../src/types/opencode.js";
import { testConfig } from "./helpers/context.js";

interface Fixture {
  hub: EventHub;
  metrics: Metrics;
  url: string;
  close: () => Promise<void>;
  connectionCount: () => number;
  /** Connections whose response the fixture server observed closing. */
  closedCount: () => number;
}

interface FixtureOptions {
  idleTimeoutMs?: number;
  /** Delay the response head by this long, simulating a hung connect phase. */
  beforeHeadMs?: number;
  /** Answer `/api/event` with this status instead of a `200` stream. */
  rejectStatus?: number;
}

/** Start a fake `/api/event` server and point an EventHub at it. */
async function fixture(
  writeFrames: (response: http.ServerResponse, connection: number) => () => void,
  options: FixtureOptions = {},
): Promise<Fixture> {
  let connections = 0;
  let closed = 0;
  const cleanups: Array<() => void> = [];

  const server = http.createServer((request, response) => {
    if (!request.url?.startsWith("/api/event")) {
      response.writeHead(404);
      response.end();
      return;
    }
    connections += 1;
    const connection = connections;
    response.on("close", () => {
      closed += 1;
    });
    const start = (): void => {
      if (options.rejectStatus !== undefined) {
        response.writeHead(options.rejectStatus);
        response.end();
        return;
      }
      response.writeHead(200, { "content-type": "text/event-stream" });
      cleanups.push(writeFrames(response, connection));
    };
    if (options.beforeHeadMs === undefined) start();
    else setTimeout(start, options.beforeHeadMs);
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address() as AddressInfo;
  const url = `http://127.0.0.1:${address.port}`;

  const config = testConfig();
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });
  const upstream = {
    resolve: async () => ({ url, password: undefined, source: "env" as const }),
  } as unknown as UpstreamProcess;

  const hub = new EventHub(upstream, config, log, metrics, {
    ...(options.idleTimeoutMs === undefined ? {} : { idleTimeoutMs: options.idleTimeoutMs }),
  });

  return {
    hub,
    metrics,
    url,
    connectionCount: () => connections,
    closedCount: () => closed,
    close: async () => {
      for (const cleanup of cleanups) cleanup();
      await hub.stop();
      // Never let a leaked response body hang the suite teardown.
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

/** Counter value for one label set out of `registry.getMetricsAsJSON()`. */
async function counterValue(metrics: Metrics, name: string, labels: Record<string, string>): Promise<number> {
  const json = (await metrics.registry.getMetricsAsJSON()) as unknown as Array<{
    name: string;
    values?: Array<{ labels?: Record<string, string>; value: number }>;
  }>;
  const entry = json.find((item) => item.name === name);
  const match = entry?.values?.find((value) =>
    Object.entries(labels).every(([key, expected]) => value.labels?.[key] === expected),
  );
  return match?.value ?? 0;
}

/** Gauge value out of `registry.getMetricsAsJSON()`. */
async function gaugeValue(metrics: Metrics, name: string): Promise<number | undefined> {
  const json = (await metrics.registry.getMetricsAsJSON()) as unknown as Array<{
    name: string;
    values?: Array<{ value: number }>;
  }>;
  return json.find((item) => item.name === name)?.values?.[0]?.value;
}

function frame(event: OpencodeEvent): string {
  return `data: ${JSON.stringify(event)}\n\n`;
}

const active: Fixture[] = [];

afterEach(async () => {
  while (active.length > 0) {
    const item = active.pop();
    if (item) await item.close();
  }
});

describe("EventHub", () => {
  it("dispatches events to the listener registered for the session", async () => {
    const item = await fixture((response) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      response.write(": heartbeat\n\n");
      response.write(frame({ id: "e1", type: "session.text.delta", data: { sessionID: "ses_1", delta: "a" } }));
      response.write(frame({ id: "e2", type: "session.text.delta", data: { sessionID: "ses_2", delta: "b" } }));
      response.write(frame({ id: "e3", type: "session.text.delta", data: { sessionID: "ses_1", delta: "c" } }));
      return () => undefined;
    });
    active.push(item);

    const received: Array<{ type: string; delta: unknown }> = [];
    item.hub.subscribe("ses_1", (event) => {
      received.push({ type: event.type, delta: (event.data as { delta?: unknown }).delta });
    });
    item.hub.start();

    await waitFor(() => received.length >= 2);
    expect(received).toEqual([
      { type: "session.text.delta", delta: "a" },
      { type: "session.text.delta", delta: "c" },
    ]);
  });

  it("reports connectivity after server.connected", async () => {
    const item = await fixture((response) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      return () => undefined;
    });
    active.push(item);

    expect(await item.hub.ensureConnected(2_000)).toBe(true);
    expect(item.hub.connected).toBe(true);
  });

  it("stops delivering to an unsubscribed listener", async () => {
    const item = await fixture((response) => {
      const timer = setInterval(() => {
        response.write(frame({ id: `e${Date.now()}`, type: "session.text.delta", data: { sessionID: "ses_1", delta: "x" } }));
      }, 20);
      return () => clearInterval(timer);
    });
    active.push(item);

    let count = 0;
    const unsubscribe = item.hub.subscribe("ses_1", () => {
      count += 1;
    });
    item.hub.start();

    await waitFor(() => count > 0);
    unsubscribe();
    const seen = count;
    await delay(120);
    expect(count).toBe(seen);
  });

  it("ignores malformed frames instead of failing the stream", async () => {
    const item = await fixture((response) => {
      response.write("data: {not json}\n\n");
      response.write(": comment only\n\n");
      response.write("data: \n\n");
      response.write(frame({ id: "e1", type: "session.text.delta", data: { sessionID: "ses_1", delta: "ok" } }));
      return () => undefined;
    });
    active.push(item);

    const received: OpencodeEvent[] = [];
    item.hub.subscribe("ses_1", (event) => received.push(event));
    item.hub.start();

    await waitFor(() => received.length === 1);
    expect(received[0]?.type).toBe("session.text.delta");
  });

  it("drops a non-object JSON frame without tearing down the stream", async () => {
    const item = await fixture((response) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      // `data: null` is valid JSON but not a frame. It used to make `parsed.type`
      // throw inside `#handleFrame`; the TypeError escaped into the read loop,
      // tore the shared stream down and — because the valid frame shares this
      // chunk — the frame after it was lost as well, so every in-flight
      // completion saw a gap.
      response.write(
        `data: null\n\n${frame({ id: "e1", type: "session.text.delta", data: { sessionID: "ses_1", delta: "ok" } })}`,
      );
      return () => undefined;
    });
    active.push(item);

    const deltas: unknown[] = [];
    item.hub.subscribe("ses_1", (event) => deltas.push((event.data as { delta?: unknown }).delta));
    item.hub.start();

    await waitFor(() => deltas.length === 1);
    // Let a reconnect (and any duplicate delivery) land before asserting.
    await delay(80);

    expect(deltas).toEqual(["ok"]);
    expect(
      await counterValue(item.metrics, "opencode_api_event_frames_dropped_total", { reason: "malformed" }),
    ).toBe(1);
    // The stream must survive: no reconnect at all, and none labelled "idle".
    expect(item.connectionCount()).toBe(1);
    expect(item.closedCount()).toBe(0);
    expect(item.hub.connected).toBe(true);
    expect(
      await counterValue(item.metrics, "opencode_api_event_stream_reconnects_total", { reason: "idle" }),
    ).toBe(0);
  });

  it("labels a failed read as ended instead of idle", async () => {
    const item = await fixture((response) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      // Destroy the socket: a transport failure, not a missed heartbeat. The read
      // loop used to set `#dropReason = "idle"` for every rejection, so this
      // reconnect was counted as if the upstream had gone silent.
      const timer = setTimeout(() => response.socket?.destroy(), 100);
      return () => clearTimeout(timer);
    });
    active.push(item);

    item.hub.start();
    expect(await item.hub.ensureConnected(2_000)).toBe(true);

    await waitForAsync(
      async () =>
        (await counterValue(item.metrics, "opencode_api_event_stream_reconnects_total", { reason: "ended" })) >= 1,
      3_000,
    );
    expect(await counterValue(item.metrics, "opencode_api_event_stream_reconnects_total", { reason: "idle" })).toBe(0);
  });

  it("counts a rejected connection under reason=rejected", async () => {
    // The documented `rejected` label was never emitted: the counter was only
    // incremented after a live connection, which a hub the upstream answers 401
    // to never reaches, so the failure was invisible except for the gauge.
    const item = await fixture(() => () => undefined, { rejectStatus: 401 });
    active.push(item);

    item.hub.start();
    await waitForAsync(
      async () =>
        (await counterValue(item.metrics, "opencode_api_event_stream_reconnects_total", { reason: "rejected" })) >= 1,
      3_000,
    );
    expect(item.hub.connected).toBe(false);
    expect(await counterValue(item.metrics, "opencode_api_event_stream_connected", {})).toBe(0);
  });

  it("releases every concurrent ensureConnected waiter", async () => {
    const item = await fixture((response) => {
      const timer = setTimeout(() => response.write(frame({ id: "e0", type: "server.connected", data: {} })), 120);
      return () => clearTimeout(timer);
    });
    active.push(item);

    const started = Date.now();
    const results = await Promise.all([
      item.hub.ensureConnected(3_000),
      item.hub.ensureConnected(3_000),
      item.hub.ensureConnected(3_000),
    ]);

    expect(results).toEqual([true, true, true]);
    // Every waiter must be released when the stream connects, not just the last
    // one registered (which used to leave the others blocked for the timeout).
    expect(Date.now() - started).toBeLessThan(1_500);
  });

  it("resolves pending ensureConnected waiters when the hub stops", async () => {
    const item = await fixture(() => () => undefined);
    active.push(item);

    const pending = item.hub.ensureConnected(5_000);
    await delay(30);
    const started = Date.now();
    await item.hub.stop();
    expect(await pending).toBe(false);
    expect(Date.now() - started).toBeLessThan(1_000);
  });

  it("reconnects after the stream drops and notifies subscribers", async () => {
    const item = await fixture((response, connection) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      response.write(frame({ id: "e1", type: "session.text.delta", data: { sessionID: "ses_1", delta: `conn${connection}` } }));
      if (connection === 1) {
        const timer = setTimeout(() => response.end(), 30);
        return () => clearTimeout(timer);
      }
      return () => undefined;
    });
    active.push(item);

    let reconnects = 0;
    item.hub.onReconnect(() => {
      reconnects += 1;
    });
    const deltas: unknown[] = [];
    item.hub.subscribe("ses_1", (event) => deltas.push((event.data as { delta?: unknown }).delta));
    item.hub.start();

    await waitFor(() => reconnects > 0 && deltas.includes("conn2"), 8_000);
    expect(deltas).toContain("conn1");
    expect(deltas).toContain("conn2");
  });

  it("cancels the upstream response when the hub stops", async () => {
    const item = await fixture((response) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      return () => undefined;
    });
    active.push(item);

    expect(await item.hub.ensureConnected(2_000)).toBe(true);
    expect(item.connectionCount()).toBe(1);
    expect(item.closedCount()).toBe(0);

    await item.hub.stop();

    // Without `reader.cancel()` the response body stays open, so the fixture
    // never observes the connection closing.
    await waitFor(() => item.closedCount() === 1);
  });

  it("reconnects when the upstream stops sending heartbeats", async () => {
    const item = await fixture((response) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      // Then nothing: a half-open socket that never ends the response.
      return () => undefined;
    }, { idleTimeoutMs: 150 });
    active.push(item);

    let reconnectObservedDisconnect = false;
    item.hub.onReconnect(() => {
      if (!item.hub.connected) reconnectObservedDisconnect = true;
    });

    item.hub.start();
    expect(await item.hub.ensureConnected(2_000)).toBe(true);

    // The idle watchdog must fail the silent stream so the loop reconnects; the
    // fixture answers `server.connected` again on the second connection.
    await waitFor(() => item.connectionCount() >= 2 && item.hub.connected);
    expect(reconnectObservedDisconnect).toBe(true);
    // The abandoned connection is cancelled, not left open.
    await waitFor(() => item.closedCount() >= 1);
  });

  it("does not carry a partial frame across a reconnect", async () => {
    const item = await fixture((response, connection) => {
      if (connection === 1) {
        response.write(frame({ id: "e0", type: "server.connected", data: {} }));
        // A frame cut in half: the terminating blank line never arrives before
        // the connection drops, so its buffered bytes must be discarded rather
        // than prefixed to the first frame of the next connection.
        response.write('data: {"id":"e1","type":"session.text.delta","data":{"sessionID":"ses_1","delta":"stale');
        const timer = setTimeout(() => response.end(), 20);
        return () => clearTimeout(timer);
      }
      response.write(frame({ id: "e2", type: "server.connected", data: {} }));
      response.write(frame({ id: "e3", type: "session.text.delta", data: { sessionID: "ses_1", delta: "intact" } }));
      return () => undefined;
    });
    active.push(item);

    const received: OpencodeEvent[] = [];
    item.hub.subscribe("ses_1", (event) => received.push(event));
    item.hub.start();

    await waitFor(() => received.length >= 1, 8_000);
    // Let any later dispatch land, so a cross-connection leak cannot hide.
    await delay(80);

    expect(received.map((event) => event.id)).toEqual(["e3"]);
    expect(received.map((event) => (event.data as { delta?: unknown }).delta)).toEqual(["intact"]);
  });

  it("decodes a multi-byte character split across two chunks", async () => {
    const payload = frame({
      id: "e1",
      type: "session.text.delta",
      data: { sessionID: "ses_1", delta: "héllo ✓" },
    });
    const bytes = Buffer.from(payload, "utf8");
    // Split the two-byte "é" across two chunks: the streaming decoder must hold
    // the partial code point until the second chunk completes it.
    const splitAt = bytes.indexOf(Buffer.from("é", "utf8")) + 1;
    expect(splitAt).toBeGreaterThan(0);

    const item = await fixture((response) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      response.write(bytes.subarray(0, splitAt));
      const timer = setTimeout(() => response.write(bytes.subarray(splitAt)), 20);
      return () => clearTimeout(timer);
    });
    active.push(item);

    const deltas: unknown[] = [];
    item.hub.subscribe("ses_1", (event) => deltas.push((event.data as { delta?: unknown }).delta));
    item.hub.start();

    await waitFor(() => deltas.length === 1);
    expect(deltas).toEqual(["héllo ✓"]);
  });

  it("bounds the connect phase instead of waiting for the header timeout", async () => {
    // The fixture accepts the connection and only then delays the response head,
    // which is the half-open case the idle watchdog cannot see: the watchdog only
    // wraps `reader.read()`.
    const item = await fixture(
      (response) => {
        response.write(frame({ id: "e0", type: "server.connected", data: {} }));
        return () => undefined;
      },
      { idleTimeoutMs: 100, beforeHeadMs: 150 },
    );
    active.push(item);

    // The old code parked `#loop` in `await fetch()` for undici's header timeout,
    // so the hub never re-attempted and every turn failed with
    // `503 event_stream_unavailable`.
    expect(await item.hub.ensureConnected(250)).toBe(false);
    await waitFor(() => item.connectionCount() >= 2, 3_000);
  });

  it("grows the reconnect interval when the stream keeps flapping", async () => {
    const item = await fixture((response) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      response.write(frame({ id: "e1", type: "session.text.delta", data: { sessionID: "ses_1", delta: "x" } }));
      // End the body immediately: a slow-consumer overflow looks exactly like
      // this. The response head must no longer reset the backoff.
      setImmediate(() => response.end());
      return () => undefined;
    });
    active.push(item);

    let reconnects = 0;
    item.hub.onReconnect(() => {
      reconnects += 1;
    });
    item.hub.start();

    expect(await item.hub.ensureConnected(2_000)).toBe(true);
    await waitFor(() => reconnects >= 2, 5_000);
    // Pre-fix the delay was reset to 250 ms by the response head on every
    // attempt, i.e. four reconnects per second forever.
    expect(item.hub.reconnectDelayMs).toBeGreaterThan(250);
  });

  it("zeroes event_stream_connected when the hub stops", async () => {
    const item = await fixture((response) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      return () => undefined;
    });
    active.push(item);

    expect(await item.hub.ensureConnected(2_000)).toBe(true);
    expect(await gaugeValue(item.metrics, "opencode_api_event_stream_connected")).toBe(1);

    await item.hub.stop();
    // `stop()` cleared `#connected` before the loop unwound, so the `finally`
    // never saw the transition and the exposition kept reporting 1 after shutdown.
    expect(await gaugeValue(item.metrics, "opencode_api_event_stream_connected")).toBe(0);
  });

  it("counts reconnects and dropped frames by reason", async () => {
    const item = await fixture((response) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      // Delivered to nobody: no subscriber for this session.
      response.write(frame({ id: "e1", type: "session.text.delta", data: { sessionID: "ses_absent", delta: "a" } }));
      // No `sessionID` at all: not routable to any turn.
      response.write(frame({ id: "e2", type: "session.text.delta", data: { delta: "b" } }));
      response.write("data: {not json}\n\n");
      response.write(frame({ id: "e3", type: "session.text.delta", data: { sessionID: "ses_1", delta: "c" } }));
      // Then let the idle watchdog fire so the reconnect is counted too.
      return () => undefined;
    }, { idleTimeoutMs: 120 });
    active.push(item);

    const received: OpencodeEvent[] = [];
    item.hub.subscribe("ses_1", (event) => received.push(event));
    item.hub.start();

    await waitFor(() => received.length === 1, 3_000);

    const dropped = async (reason: string): Promise<number> =>
      await counterValue(item.metrics, "opencode_api_event_frames_dropped_total", { reason });
    expect(await dropped("no_subscriber")).toBe(1);
    expect(await dropped("no_session")).toBe(1);
    expect(await dropped("malformed")).toBe(1);

    // The fixture then goes silent, so the idle watchdog fails the connection and
    // the reconnect is counted with its trigger.
    await waitForAsync(
      async () =>
        (await counterValue(item.metrics, "opencode_api_event_stream_reconnects_total", { reason: "idle" })) >= 1,
      3_000,
    );
  });

  it("keeps a healthy stream connected past several idle-timeout periods", async () => {
    const idleTimeoutMs = 500;
    const item = await fixture((response) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      // A healthy upstream keeps the idle watchdog satisfied with heartbeats. The
      // connect watchdog used to be an un-cancellable `AbortSignal.timeout()` that
      // stayed attached to the response body, so it aborted this stream at the
      // first deadline (45 s in production) and forced a reconnect under every
      // in-flight turn.
      const timer = setInterval(() => response.write(": heartbeat\n\n"), 50);
      return () => clearInterval(timer);
    }, { idleTimeoutMs });
    active.push(item);

    item.hub.start();
    expect(await item.hub.ensureConnected(2_000)).toBe(true);

    // Stay connected for three full idle periods: the body must never be aborted.
    await delay(idleTimeoutMs * 3);

    expect(item.connectionCount()).toBe(1);
    expect(item.closedCount()).toBe(0);
    expect(item.hub.connected).toBe(true);
    expect(await gaugeValue(item.metrics, "opencode_api_event_stream_connected")).toBe(1);
    expect(
      await counterValue(item.metrics, "opencode_api_event_stream_reconnects_total", { reason: "idle" }),
    ).toBe(0);
  });

  it("drops an unterminated frame past the buffer cap and stays connected", async () => {
    const item = await fixture((response) => {
      response.write(frame({ id: "e0", type: "server.connected", data: {} }));
      // More than the 1 MiB assembly cap without a single blank line: the partial
      // frame is unusable, so it must be dropped instead of retained, and the hub
      // must keep consuming the stream.
      response.write(": heartbeat\n".repeat(120_000));
      // Terminate the partial line left in the buffer, then send a real frame.
      response.write("\n");
      response.write(frame({ id: "e1", type: "session.text.delta", data: { sessionID: "ses_1", delta: "ok" } }));
      return () => undefined;
    });
    active.push(item);

    const deltas: unknown[] = [];
    item.hub.subscribe("ses_1", (event) => deltas.push((event.data as { delta?: unknown }).delta));
    item.hub.start();

    await waitFor(() => deltas.length === 1);
    expect(deltas).toEqual(["ok"]);

    // The oversized partial frame is counted as malformed, the buffer was reset
    // (the frame above could only parse from a clean buffer), and the connection
    // survived: no reconnect, no close.
    expect(
      await counterValue(item.metrics, "opencode_api_event_frames_dropped_total", { reason: "malformed" }),
    ).toBeGreaterThanOrEqual(1);
    expect(item.connectionCount()).toBe(1);
    expect(item.closedCount()).toBe(0);
    expect(item.hub.connected).toBe(true);
  });

  it("keeps one event loop after stop() followed by start()", async () => {
    let live = 0;
    let maxLive = 0;
    const item = await fixture((response, connection) => {
      live += 1;
      maxLive = Math.max(maxLive, live);
      let released = false;
      response.on("close", () => {
        if (released) return;
        released = true;
        live -= 1;
      });

      response.write(frame({ id: `e0-${connection}`, type: "server.connected", data: {} }));
      if (connection === 1) {
        // End the body: the loop drops into its reconnect delay, which is exactly
        // where a stale loop used to wake up next to the loop a later `start()`
        // had spawned, consuming a second upstream stream in parallel.
        setImmediate(() => response.end());
        return () => undefined;
      }
      response.write(frame({ id: "e1", type: "session.text.delta", data: { sessionID: "ses_1", delta: "once" } }));
      return () => undefined;
    });
    active.push(item);

    const deltas: unknown[] = [];
    item.hub.subscribe("ses_1", (event) => deltas.push((event.data as { delta?: unknown }).delta));
    item.hub.start();

    expect(await item.hub.ensureConnected(2_000)).toBe(true);
    // The first connection ended, so the loop is sleeping in its 250 ms backoff.
    await waitFor(() => item.closedCount() === 1);

    // Replace the loop while it is parked in that delay. Pre-fix the old loop woke
    // up, observed `#running === true` again and reconnected beside the new one.
    await item.hub.stop();
    item.hub.start();

    expect(await item.hub.ensureConnected(2_000)).toBe(true);
    await waitFor(() => deltas.length >= 1);
    // Past the stale loop's wake-up point.
    await delay(600);

    // Both loops used to read a stream and deliver the same frame, and both
    // upstream connections were open at once.
    expect(deltas).toEqual(["once"]);
    expect(maxLive).toBe(1);
    expect(item.connectionCount()).toBe(2);
  });

  it("accepts a BOM-prefixed lone-CR framed stream (I-07)", async () => {
    const item = await fixture((response) => {
      // A BOM prefixes the very first field name and every line ends in a lone
      // CR. Literal `data:` matching and an `\n\n`-only frame split missed both.
      response.write(`\uFEFFdata: ${JSON.stringify({ id: "e0", type: "server.connected", data: {} })}\r\r`);
      response.write(
        `data: ${JSON.stringify({
          id: "e1",
          type: "session.text.delta",
          data: { sessionID: "ses_1", delta: "cr" },
        })}\r\r`,
      );
      return () => undefined;
    });
    active.push(item);

    const received: unknown[] = [];
    item.hub.subscribe("ses_1", (event) => received.push((event.data as { delta?: unknown }).delta));

    expect(await item.hub.ensureConnected(2_000)).toBe(true);
    await waitFor(() => received.length >= 1);
    expect(received).toEqual(["cr"]);
    expect(item.hub.connected).toBe(true);
  });

  it("splits frames that mix CRLF and lone-CR terminators (I-07)", async () => {
    const item = await fixture((response) => {
      response.write(`data: ${JSON.stringify({ id: "e0", type: "server.connected", data: {} })}\r\n\r\n`);
      response.write(
        `data: ${JSON.stringify({
          id: "e1",
          type: "session.text.delta",
          data: { sessionID: "ses_1", delta: "mixed" },
        })}\r\r`,
      );
      return () => undefined;
    });
    active.push(item);

    const received: unknown[] = [];
    item.hub.subscribe("ses_1", (event) => received.push((event.data as { delta?: unknown }).delta));

    expect(await item.hub.ensureConnected(2_000)).toBe(true);
    await waitFor(() => received.length >= 1);
    expect(received).toEqual(["mixed"]);
  });
});

describe("EventHub diagnostics (F-05)", () => {
  it("exposes read-only frame/reconnect counters and timestamps", async () => {
    const item = await fixture((response, connection) => {
      response.write(frame({ id: `e${connection}_connected`, type: "server.connected", data: {} }));
      response.write(
        frame({
          id: `e${connection}_delta`,
          type: "session.text.delta",
          data: { sessionID: "ses_1", delta: `conn${connection}` },
        }),
      );
      if (connection === 1) {
        const timer = setTimeout(() => response.end(), 30);
        return () => clearTimeout(timer);
      }
      return () => undefined;
    });
    active.push(item);

    expect(item.hub.frameCount).toBe(0);
    expect(item.hub.reconnectCount).toBe(0);
    expect(item.hub.lastConnectedAt).toBeUndefined();
    expect(item.hub.lastFrameAt).toBeUndefined();
    expect(item.hub.lastReconnectAt).toBeUndefined();
    const initial = item.hub.snapshot();
    expect(initial).toMatchObject({
      started: false,
      connected: false,
      reconnectCount: 0,
      frameCount: 0,
      lastConnectedAt: null,
      lastFrameAt: null,
      lastReconnectAt: null,
      droppedFrames: { malformed: 0, no_session: 0, no_subscriber: 0 },
    });

    item.hub.start();
    await waitForAsync(
      async () => item.hub.reconnectCount >= 1 && item.hub.frameCount >= 4 && item.hub.lastReconnectAt !== undefined,
      5_000,
    );

    const lastConnectedAt = item.hub.lastConnectedAt;
    const lastFrameAt = item.hub.lastFrameAt;
    const lastReconnectAt = item.hub.lastReconnectAt;
    expect(lastConnectedAt).toEqual(expect.any(Number));
    expect(lastFrameAt).toEqual(expect.any(Number));
    expect(lastReconnectAt).toEqual(expect.any(Number));
    expect(lastFrameAt as number).toBeGreaterThanOrEqual(lastConnectedAt as number);
    expect(item.hub.reconnectCount).toBeGreaterThanOrEqual(1);
    expect(item.hub.frameCount).toBeGreaterThanOrEqual(4);

    const snapshot = item.hub.snapshot();
    expect(snapshot).toMatchObject({
      started: true,
      connected: true,
      generation: item.hub.generation,
      reconnectDelayMs: item.hub.reconnectDelayMs,
      reconnectCount: item.hub.reconnectCount,
      frameCount: item.hub.frameCount,
      lastConnectedAt,
      lastFrameAt,
      lastReconnectAt,
    });

    // Stopping the hub keeps the last diagnostics readable for an operator.
    await item.hub.stop();
    expect(item.hub.lastConnectedAt).toBe(lastConnectedAt);
    expect(item.hub.lastFrameAt).toBe(lastFrameAt);
    expect(item.hub.lastReconnectAt).toBe(lastReconnectAt);
    expect(item.hub.reconnectCount).toBe(snapshot.reconnectCount);
    expect(item.hub.frameCount).toBe(snapshot.frameCount);
  });
});

async function waitFor(predicate: () => boolean, timeoutMs = 3_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await delay(10);
  }
  throw new Error("timed out waiting for condition");
}

async function waitForAsync(predicate: () => Promise<boolean>, timeoutMs = 3_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await delay(10);
  }
  throw new Error("timed out waiting for condition");
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
