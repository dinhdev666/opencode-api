import http from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { createLogger } from "../src/logger.js";
import { createMetrics } from "../src/metrics/registry.js";
import { EventHub } from "../src/upstream/events.js";
import type { UpstreamProcess } from "../src/upstream/process.js";
import type { OpencodeEvent } from "../src/types/opencode.js";
import { testConfig } from "./helpers/context.js";

interface Fixture {
  hub: EventHub;
  url: string;
  close: () => Promise<void>;
  connectionCount: () => number;
  /** Connections whose response the fixture server observed closing. */
  closedCount: () => number;
}

/** Start a fake `/api/event` server and point an EventHub at it. */
async function fixture(
  writeFrames: (response: http.ServerResponse, connection: number) => () => void,
  options: { idleTimeoutMs?: number } = {},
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
    response.on("close", () => {
      closed += 1;
    });
    response.writeHead(200, { "content-type": "text/event-stream" });
    cleanups.push(writeFrames(response, connections));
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

  const hub = new EventHub(upstream, config, log, metrics, options);

  return {
    hub,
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
});

async function waitFor(predicate: () => boolean, timeoutMs = 3_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await delay(10);
  }
  throw new Error("timed out waiting for condition");
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
