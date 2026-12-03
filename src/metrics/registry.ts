/**
 * Prometheus metrics. All collectors live in a dedicated registry so tests can
 * create isolated instances.
 */
import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from "prom-client";

export interface Metrics {
  readonly registry: Registry;
  readonly httpRequests: Counter<"method" | "route" | "status">;
  readonly httpDuration: Histogram<"method" | "route" | "status">;
  readonly upstreamRequests: Counter<"operation" | "outcome">;
  readonly upstreamDuration: Histogram<"operation">;
  readonly tokens: Counter<"model" | "direction">;
  readonly completions: Counter<"surface" | "model" | "stream" | "finish_reason">;
  readonly activeStreams: Gauge<"surface">;
  readonly upstreamRestarts: Counter<"reason">;
  readonly sessionCache: Gauge<"state">;
  /** 1 while the global upstream event stream is connected, 0 otherwise. */
  readonly eventStream: Gauge;
}

export function createMetrics(options: { enabled: boolean; prefix?: string } = { enabled: true }): Metrics {
  const registry = new Registry();
  const prefix = options.prefix ?? "opencode_api_";

  if (options.enabled) {
    collectDefaultMetrics({ register: registry, prefix });
  }

  const httpRequests = new Counter({
    name: `${prefix}http_requests_total`,
    help: "Total HTTP requests handled by the gateway.",
    labelNames: ["method", "route", "status"] as const,
    registers: [registry],
  });

  const httpDuration = new Histogram({
    name: `${prefix}http_request_duration_seconds`,
    help: "HTTP request latency in seconds.",
    labelNames: ["method", "route", "status"] as const,
    buckets: [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600],
    registers: [registry],
  });

  const upstreamRequests = new Counter({
    name: `${prefix}upstream_requests_total`,
    help: "Requests issued to the OpenCode upstream API.",
    labelNames: ["operation", "outcome"] as const,
    registers: [registry],
  });

  const upstreamDuration = new Histogram({
    name: `${prefix}upstream_request_duration_seconds`,
    help: "Latency of OpenCode upstream API calls.",
    labelNames: ["operation"] as const,
    buckets: [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300],
    registers: [registry],
  });

  const tokens = new Counter({
    name: `${prefix}tokens_total`,
    help: "Model tokens reported by the upstream provider.",
    labelNames: ["model", "direction"] as const,
    registers: [registry],
  });

  const completions = new Counter({
    name: `${prefix}completions_total`,
    help: "Completed chat/completion requests per public surface.",
    labelNames: ["surface", "model", "stream", "finish_reason"] as const,
    registers: [registry],
  });

  const activeStreams = new Gauge({
    name: `${prefix}active_streams`,
    help: "Number of in-flight streaming responses.",
    labelNames: ["surface"] as const,
    registers: [registry],
  });

  const upstreamRestarts = new Counter({
    name: `${prefix}upstream_restarts_total`,
    help: "Number of times the managed OpenCode server was (re)started.",
    labelNames: ["reason"] as const,
    registers: [registry],
  });

  const sessionCache = new Gauge({
    name: `${prefix}session_cache_entries`,
    help: "Entries currently held in the sticky session cache.",
    labelNames: ["state"] as const,
    registers: [registry],
  });

  const eventStream = new Gauge({
    name: `${prefix}event_stream_connected`,
    help: "1 while the upstream event stream is connected, 0 otherwise.",
    registers: [registry],
  });

  return {
    registry,
    httpRequests,
    httpDuration,
    upstreamRequests,
    upstreamDuration,
    tokens,
    completions,
    activeStreams,
    upstreamRestarts,
    sessionCache,
    eventStream,
  };
}
