/**
 * Regression tests for the single, refreshed idle watchdog in `EventHub`.
 *
 * `src/upstream/events.ts` used to wrap every `reader.read()` in a
 * `withIdleDeadline()` promise race — a timer plus two promises per chunk. It now
 * keeps ONE timer per connection, refreshed with `timer.refresh()` before each
 * read; on expiry the timer sets `idleExpired` and calls `reader.cancel()`, and
 * the read loop throws the same `IdleReadTimeoutError` so the reconnect metric
 * still reports `reason="idle"`.
 *
 * Every case drives a real `http.createServer` SSE fixture with an `EventHub`
 * pointed at `http://127.0.0.1:<port>` through `EventHubOptions.idleTimeoutMs`.
 * No live OpenCode server and no external network is involved.
 */
import http from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { createLogger } from "../src/logger.js";
import { createMetrics, type Metrics } from "../src/metrics/registry.js";
import type { OpencodeEvent } from "../src/types/opencode.js";
import { EventHub } from "../src/upstream/events.js";
import type { UpstreamProcess } from "../src/upstream/process.js";
import { testConfig } from "./helpers/context.js";

/** Small enough to keep the file fast, large enough to survive CI scheduling. */
const IDLE_TIMEOUT_MS = 120;
const RECONNECTS = "opencode_api_event_stream_reconnects_total";
const CONNECTED = "opencode_api_event_stream_connected";
/** The `reason` label the reconnect metric must carry for a silent stream. */
const IDLE_LABEL: Record<string, string> = { reason: "idle" };
/** Cadence of a stream that must never look idle: four chunks per idle period. */
const FRAME_INTERVAL_MS = IDLE_TIMEOUT_MS / 4;

interface Fixture {
  hub: EventHub;
  metrics: Metrics;
  connectionCount: () => number;
  /** Connections whose response the fixture server observed closing. */
  closedCount: () => number;
  close: () => Promise<void>;
}

interface FixtureOptions {
  idleTimeoutMs?: number;
}

/**
 * Start a fake `/api/event` server and point an `EventHub` at it.
 *
 * `writeFrames` owns the response head: a handler that writes nothing at all is
 * the "server never answers" case, which no shared prelude could express.
 */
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
    // The hub cancels the body on every exit path, so a later fixture write hits
    // a destroyed stream. Without this listener that `error` event is unhandled
    // and fails the suite instead of the assertion under test.
    response.on("error", () => undefined);
    cleanups.push(writeFrames(response, connection));
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address() as AddressInfo;

  const config = testConfig();
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });
  const upstream = {
    resolve: async () => ({ url: `http://127.0.0.1:${address.port}`, password: undefined, source: "env" as const }),
  } as unknown as UpstreamProcess;

  const hub = new EventHub(upstream, config, log, metrics, {
    ...(options.idleTimeoutMs === undefined ? {} : { idleTimeoutMs: options.idleTimeoutMs }),
  });

  return {
    hub,
    metrics,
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

/** Series of one metric out of `registry.getMetricsAsJSON()`. */
async function metricSeries(
  metrics: Metrics,
  name: string,
): Promise<Array<{ labels: Record<string, string>; value: number }>> {
  const json = (await metrics.registry.getMetricsAsJSON()) as unknown as Array<{
    name: string;
    values?: Array<{ labels?: Record<string, string>; value: number }>;
  }>;
  return (json.find((entry) => entry.name === name)?.values ?? []).map((value) => ({
    labels: value.labels ?? {},
    value: value.value,
  }));
}

/**
 * Value of one label set; zero when the series never materialised.
 *
 * prom-client only creates a labelled series once it is incremented, so `0` and
 * "absent" differ, and the assertions below use `metricSeries()` when the
 * difference matters.
 */
async function counterValue(metrics: Metrics, name: string, labels: Record<string, string>): Promise<number> {
  const match = (await metricSeries(metrics, name)).find((series) =>
    Object.entries(labels).every(([key, expected]) => series.labels[key] === expected),
  );
  return match?.value ?? 0;
}

/** Gauge value out of `registry.getMetricsAsJSON()`. */
async function gaugeValue(metrics: Metrics, name: string): Promise<number | undefined> {
  return (await metricSeries(metrics, name))[0]?.value;
}

function frame(event: OpencodeEvent): string {
  return `data: ${JSON.stringify(event)}\n\n`;
}

const CONNECTED_FRAME = frame({ id: "e0", type: "server.connected", data: {} });

function deltaFrame(connection: number): string {
  return frame({
    id: `e1-${connection}`,
    type: "session.text.delta",
    data: { sessionID: "ses_watchdog", delta: `conn${connection}` },
  });
}

/** Comment-only frame: no `data`, but still a chunk arriving on the socket. */
const HEARTBEAT_FRAME = ": heartbeat\n\n";

function sseHead(response: http.ServerResponse): void {
  response.writeHead(200, { "content-type": "text/event-stream" });
}

/** Write to a response the hub may already have cancelled. */
function write(response: http.ServerResponse, text: string): void {
  if (response.destroyed || response.writableEnded) return;
  response.write(text);
}

const active: Fixture[] = [];

afterEach(async () => {
  while (active.length > 0) {
    const item = active.pop();
    if (item) await item.close();
  }
});

describe("EventHub idle watchdog with a refreshed per-connection timer", () => {
  it("keeps a stream that sends data faster than the idle timeout connected", async () => {
    const item = await fixture((response) => {
      sseHead(response);
      write(response, CONNECTED_FRAME);
      const timer = setInterval(() => write(response, deltaFrame(1)), FRAME_INTERVAL_MS);
      return () => clearInterval(timer);
    }, { idleTimeoutMs: IDLE_TIMEOUT_MS });
    active.push(item);

    item.hub.start();
    expect(await item.hub.ensureConnected(2_000)).toBe(true);

    // Three full idle periods of sub-timeout traffic. A timer armed once per
    // connection and never refreshed would declare this healthy stream idle at
    // its first deadline and force a reconnect, so this is the property the
    // per-read `refresh()` must preserve.
    await delay(IDLE_TIMEOUT_MS * 3);

    expect(item.connectionCount()).toBe(1);
    expect(item.closedCount()).toBe(0);
    expect(item.hub.connected).toBe(true);
    expect(await gaugeValue(item.metrics, CONNECTED)).toBe(1);
    // No `reason="idle"` series — indeed no reconnect series at all.
    expect(await counterValue(item.metrics, RECONNECTS, IDLE_LABEL)).toBe(0);
    expect(await metricSeries(item.metrics, RECONNECTS)).toEqual([]);
  });

  it("reconnects with reason=idle when the stream goes silent after the head", async () => {
    const item = await fixture((response) => {
      sseHead(response);
      write(response, CONNECTED_FRAME);
      // Then nothing: a half-open socket that never ends the response.
      return () => undefined;
    }, { idleTimeoutMs: IDLE_TIMEOUT_MS });
    active.push(item);

    item.hub.start();
    expect(await item.hub.ensureConnected(2_000)).toBe(true);

    // The watchdog must fail the silent stream, and the reconnect it triggers
    // must still be reported under the documented `idle` trigger.
    await waitForAsync(async () => (await counterValue(item.metrics, RECONNECTS, IDLE_LABEL)) >= 1, 2_000);
    await waitFor(() => item.connectionCount() >= 2, 2_000);
    // The abandoned connection is cancelled, not left open.
    await waitFor(() => item.closedCount() >= 1, 2_000);
  });

  it("treats silence between chunks as idle and reconnects promptly", async () => {
    let lastFrameAt = 0;
    const item = await fixture((response) => {
      sseHead(response);
      write(response, CONNECTED_FRAME);
      write(response, deltaFrame(1));
      lastFrameAt = Date.now();
      // Then nothing: the stream was healthy for one frame and stops mid-flight,
      // which is not the same as never having sent the head.
      return () => undefined;
    }, { idleTimeoutMs: IDLE_TIMEOUT_MS });
    active.push(item);

    item.hub.start();
    expect(await item.hub.ensureConnected(2_000)).toBe(true);

    // The watchdog is refreshed per read, so silence *after* a chunk expires one
    // idle period after that chunk, not one period after the connection opened.
    // The deadline is two periods: generous, and not an exact-duration
    // assertion. The reconnect attempt itself then follows the 250 ms backoff
    // floor, so the second connection gets its own, larger deadline.
    await waitForAsync(async () => (await counterValue(item.metrics, RECONNECTS, IDLE_LABEL)) >= 1, IDLE_TIMEOUT_MS * 2);
    expect(Date.now() - lastFrameAt).toBeLessThan(IDLE_TIMEOUT_MS * 2);
    await waitFor(() => item.connectionCount() >= 2, 2_000);
  });

  it("does not reconnect after hub.stop(), even once the watchdog period has passed", async () => {
    const item = await fixture((response) => {
      sseHead(response);
      write(response, CONNECTED_FRAME);
      const timer = setInterval(() => write(response, HEARTBEAT_FRAME), FRAME_INTERVAL_MS);
      return () => clearInterval(timer);
    }, { idleTimeoutMs: IDLE_TIMEOUT_MS });
    active.push(item);

    item.hub.start();
    expect(await item.hub.ensureConnected(2_000)).toBe(true);
    await item.hub.stop();

    const connectionsAfterStop = item.connectionCount();
    expect(connectionsAfterStop).toBe(1);
    expect(item.hub.connected).toBe(false);

    // Longer than one watchdog period plus the reconnect floor. A timer that
    // outlived the read loop would fire in this window and wake the loop for
    // another attempt; the count must stay exactly where `stop()` left it.
    await delay(IDLE_TIMEOUT_MS * 2 + 400);
    expect(item.connectionCount()).toBe(connectionsAfterStop);
    expect(await counterValue(item.metrics, RECONNECTS, IDLE_LABEL)).toBe(0);
  });

  it("counts heartbeat comments as activity but a server that never writes as idle", async () => {
    const beating = await fixture((response) => {
      sseHead(response);
      write(response, CONNECTED_FRAME);
      // Comment frames carry no `data` and reach no listener, but they are still
      // chunks arriving on the socket: the refreshed watchdog must treat them as
      // activity or a heartbeat-only upstream would be reconnected forever.
      const timer = setInterval(() => write(response, HEARTBEAT_FRAME), FRAME_INTERVAL_MS);
      return () => clearInterval(timer);
    }, { idleTimeoutMs: IDLE_TIMEOUT_MS });
    active.push(beating);

    beating.hub.start();
    expect(await beating.hub.ensureConnected(2_000)).toBe(true);
    await delay(IDLE_TIMEOUT_MS * 3);

    expect(beating.connectionCount()).toBe(1);
    expect(beating.hub.connected).toBe(true);
    expect(await counterValue(beating.metrics, RECONNECTS, IDLE_LABEL)).toBe(0);

    // Nothing at all — not even the response head. The connect-phase deadline is
    // the same idle watchdog, and it must report the same `reason="idle"` series
    // an operator filters on.
    const silent = await fixture(() => () => undefined, { idleTimeoutMs: IDLE_TIMEOUT_MS });
    active.push(silent);

    silent.hub.start();
    await waitForAsync(async () => (await counterValue(silent.metrics, RECONNECTS, IDLE_LABEL)) >= 1, 2_000);
    await waitFor(() => silent.connectionCount() >= 2, 2_000);
    expect(silent.hub.connected).toBe(false);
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
