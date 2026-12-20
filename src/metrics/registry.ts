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
  /**
   * Spend the upstream provider reported, summed by model.
   *
   * A counter, not a histogram: cost is a monotonic amount and the file already
   * uses counters for additive quantities (`tokens_total`), while a histogram
   * would need currency-specific buckets and expose `_sum`/`_count` instead of
   * the plain total an operator wants to alert on.
   */
  readonly cost: Counter<"model">;
  readonly completions: Counter<"surface" | "model" | "stream" | "finish_reason" | "error_code">;
  readonly activeStreams: Gauge<"surface">;
  /** All admitted completion turns (buffered and streamed). */
  readonly activeCompletions: Gauge<"surface" | "stream">;
  /** Time from completion admission to the first visible content event. */
  readonly timeToFirstToken: Histogram<"surface" | "model" | "stream">;
  readonly upstreamRestarts: Counter<"reason">;
  readonly sessionCache: Gauge<"state">;
  /** 1 while the global upstream event stream is connected, 0 otherwise. */
  readonly eventStream: Gauge;
  /** Reconnect attempts of the upstream event stream, by trigger. */
  readonly eventStreamReconnects: Counter<"reason">;
  /** Upstream event frames the hub could not deliver, by reason. */
  readonly eventFramesDropped: Counter<"reason">;
  /** Requests rejected by the in-process rate limiter, by bucket scope. */
  readonly rateLimitRejections: Counter<"scope">;
  /**
   * Media blocks the request budget dropped before downloading them.
   *
   * The `onOmit` hook existed but nothing in `src/` passed it, so a caller's
   * attachments could be dropped with only a prompt note to show for it. A
   * closed `reason` label (`count` = the attachment cap, `bytes` = the byte cap).
   */
  readonly attachmentOmissions: Counter<"reason">;
  /**
   * Why a turn reused or refused a cached sticky session.
   *
   * The store computed `AcquireResult.reason` on every turn and nothing read it,
   * so "the cache silently stopped working" (a tool-hash or prefix drift) was
   * invisible. The label is the store's own closed reason set.
   */
  readonly sessionCacheLookups: Counter<"result">;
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

  const cost = new Counter({
    name: `${prefix}cost_total`,
    help: "Model spend reported by the upstream provider, summed by model.",
    labelNames: ["model"] as const,
    registers: [registry],
  });

  const completions = new Counter({
    name: `${prefix}completions_total`,
    help: "Completed chat/completion requests per public surface.",
    labelNames: ["surface", "model", "stream", "finish_reason", "error_code"] as const,
    registers: [registry],
  });

  const activeStreams = new Gauge({
    name: `${prefix}active_streams`,
    help: "Number of in-flight streaming responses.",
    labelNames: ["surface"] as const,
    registers: [registry],
  });

  const activeCompletions = new Gauge({
    name: `${prefix}active_completions`,
    help: "In-flight completion turns by surface and stream mode.",
    labelNames: ["surface", "stream"] as const,
    registers: [registry],
  });

  const timeToFirstToken = new Histogram({
    name: `${prefix}time_to_first_token_seconds`,
    help: "Seconds from completion admission to the first visible content event.",
    labelNames: ["surface", "model", "stream"] as const,
    buckets: [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300],
    registers: [registry],
  });

  const upstreamRestarts = new Counter({
    name: `${prefix}upstream_restarts_total`,
    help: "Upstream server (re)starts by reason: initial, stale, invalidated or restart.",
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

  const eventStreamReconnects = new Counter({
    name: `${prefix}event_stream_reconnects_total`,
    help: "Upstream event-stream reconnects by trigger: idle, ended or rejected.",
    labelNames: ["reason"] as const,
    registers: [registry],
  });

  const eventFramesDropped = new Counter({
    name: `${prefix}event_frames_dropped_total`,
    help: "Upstream event frames the hub could not deliver, by reason: no_session, no_subscriber, malformed or stale.",
    labelNames: ["reason"] as const,
    registers: [registry],
  });

  const rateLimitRejections = new Counter({
    name: `${prefix}rate_limit_rejections_total`,
    help: "Requests rejected by the in-process rate limiter, by bucket scope.",
    labelNames: ["scope"] as const,
    registers: [registry],
  });

  const attachmentOmissions = new Counter({
    name: `${prefix}attachment_omissions_total`,
    help: "Attachments omitted by the request media budget, by reason: count or bytes.",
    labelNames: ["reason"] as const,
    registers: [registry],
  });

  const sessionCacheLookups = new Counter({
    name: `${prefix}session_cache_lookups_total`,
    help: "Sticky-session acquire decisions, by the store's own reason.",
    labelNames: ["result"] as const,
    registers: [registry],
  });

  return {
    registry,
    httpRequests,
    httpDuration,
    upstreamRequests,
    upstreamDuration,
    tokens,
    cost,
    completions,
    activeStreams,
    activeCompletions,
    timeToFirstToken,
    upstreamRestarts,
    sessionCache,
    eventStream,
    eventStreamReconnects,
    eventFramesDropped,
    rateLimitRejections,
    attachmentOmissions,
    sessionCacheLookups,
  };
}
