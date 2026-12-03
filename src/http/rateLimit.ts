/**
 * In-process token-bucket rate limiting.
 *
 * One bucket per authenticated API key (never the raw key: only a SHA-256 hash
 * is retained) plus one bucket per client address for credential-less callers
 * (never the raw address either). The limiter runs as an `onRequest` hook beside
 * `requireApiKey`, so an unauthenticated caller is rejected before any bucket is
 * touched, and `/admin/*` gets its own bucket so operator traffic cannot be
 * starved by completion traffic.
 *
 * The bucket map is bounded: an anonymous deployment cannot let a spoofed or
 * rotating client address grow it without limit.
 *
 * There is no distributed state: every gateway instance limits on its own. That
 * is deliberate — no new runtime dependency and no shared store.
 */
import { createHash } from "node:crypto";
import type { FastifyReply, FastifyRequest } from "fastify";
import { extractApiKey, isPublicPath, requestPath } from "../auth.js";
import type { Config } from "../config.js";
import { ApiError } from "../errors.js";

interface BucketState {
  /** Tokens currently available, never above the burst capacity. */
  tokens: number;
  /** Timestamp the token count was last refilled. */
  refreshedAt: number;
}

/**
 * Maximum number of live buckets per limiter.
 *
 * With `OPENCODE_ALLOW_NO_AUTH=true` callers are bucketed by client address, and
 * a spoofed or rotating address must not be able to grow the map without bound.
 * At the cap the oldest bucket is evicted; the evicted caller starts with a full
 * bucket again, which is the accepted trade-off for a bounded fairness map.
 */
export const MAX_RATE_LIMIT_BUCKETS = 10_000;

export interface TokenBucketLimiterOptions {
  /** Sustained requests per minute; `0` disables the limiter. */
  rpm: number;
  /** Bucket capacity; `0` derives `max(1, ceil(rpm / 6))`. */
  burst: number;
  /** Injectable clock, for tests. */
  now?: () => number;
  /** Live-bucket cap; defaults to `MAX_RATE_LIMIT_BUCKETS`. */
  maxBuckets?: number;
}

/** Bucket capacity when `OPENCODE_RATE_LIMIT_BURST` is left at 0. */
export function derivedBurst(rpm: number): number {
  return Math.max(1, Math.ceil(rpm / 6));
}

export class TokenBucketLimiter {
  readonly #rpm: number;
  readonly #burst: number;
  readonly #now: () => number;
  readonly #maxBuckets: number;
  readonly #buckets = new Map<string, BucketState>();

  constructor(options: TokenBucketLimiterOptions) {
    this.#rpm = Math.max(0, options.rpm);
    this.#burst = options.burst > 0 ? options.burst : derivedBurst(this.#rpm);
    this.#now = options.now ?? Date.now;
    this.#maxBuckets = Math.max(1, Math.floor(options.maxBuckets ?? MAX_RATE_LIMIT_BUCKETS));
  }

  /** False when the limiter is disabled (`rpm` is 0). */
  get enabled(): boolean {
    return this.#rpm > 0;
  }

  /** Configured burst capacity, after the derived default. */
  get burst(): number {
    return this.#burst;
  }

  /** Number of live buckets, for tests and diagnostics. */
  get size(): number {
    return this.#buckets.size;
  }

  /**
   * Consume one token for `key`.
   *
   * Returns `undefined` when the call is allowed, otherwise the number of
   * milliseconds the caller should wait before the next attempt.
   */
  take(key: string): number | undefined {
    if (!this.enabled) return undefined;

    const now = this.#now();
    const refillPerMs = this.#rpm / 60_000;
    let bucket = this.#buckets.get(key);
    if (bucket === undefined) {
      bucket = { tokens: this.#burst, refreshedAt: now };
      this.#buckets.set(key, bucket);
      // `Map` iterates in insertion order, so the first key is the oldest.
      if (this.#buckets.size > this.#maxBuckets) {
        const oldest = this.#buckets.keys().next();
        if (!oldest.done) this.#buckets.delete(oldest.value);
      }
    } else {
      const elapsed = Math.max(0, now - bucket.refreshedAt);
      bucket.tokens = Math.min(this.#burst, bucket.tokens + elapsed * refillPerMs);
      bucket.refreshedAt = now;
    }

    if (bucket.tokens >= 1) {
      bucket.tokens -= 1;
      return undefined;
    }
    return Math.max(1, Math.ceil((1 - bucket.tokens) / refillPerMs));
  }

  /** Drop every bucket; used by tests. */
  reset(): void {
    this.#buckets.clear();
  }
}

/** Hash a bucket identity so neither a raw API key nor a client address is retained. */
function bucketKey(scope: string, identity: string): string {
  return createHash("sha256").update(`${scope}\u0000${identity}`).digest("hex");
}

/**
 * Identity a request is bucketed on.
 *
 * A configured API key gets its own bucket. Every other caller — that is, any
 * caller in a deployment with `OPENCODE_ALLOW_NO_AUTH=true` — is bucketed by
 * `request.ip`, which is proxy-aware when `trustProxy` is enabled, so one client
 * cannot spend another client's budget. Caller-supplied headers are never used,
 * because an arbitrary value would grow the bucket map without bound.
 */
function bucketIdentity(config: Config, request: FastifyRequest): string {
  const presented = extractApiKey(request);
  if (presented !== undefined && config.apiKeys.includes(presented)) return `key:${presented}`;
  return `ip:${request.ip.length > 0 ? request.ip : "unknown"}`;
}

/** Limiter pair wired into the request lifecycle. */
export interface RateLimiters {
  readonly api: TokenBucketLimiter;
  readonly admin: TokenBucketLimiter;
}

export function createRateLimiters(config: Config, now?: () => number): RateLimiters {
  const options = { rpm: config.rateLimitRpm, burst: config.rateLimitBurst, ...(now ? { now } : {}) };
  return { api: new TokenBucketLimiter(options), admin: new TokenBucketLimiter(options) };
}

/**
 * Build the rate-limiting `onRequest` hook.
 *
 * Health/metrics probes and preflight requests are exempt; `/admin/*` uses the
 * admin bucket. Authenticated callers are bucketed per configured key, every
 * other caller per client address (see `bucketIdentity`). A rejected request
 * answers `429 rate_limit_error` with the documented `retry-after` header
 * (Fastify's error handler derives it from `retryAfterMs`).
 */
export function requireRateLimit(config: Config, limiters: RateLimiters, onReject?: (scope: "api" | "admin") => void) {
  return async function rateLimit(request: FastifyRequest, _reply: FastifyReply): Promise<void> {
    if (!limiters.api.enabled) return;
    const path = requestPath(request);
    if (isPublicPath(path) || path === "/metrics" || request.method === "OPTIONS") return;

    const scope = path === "/admin" || path.startsWith("/admin/") ? "admin" : "api";
    const limiter = scope === "admin" ? limiters.admin : limiters.api;
    const retryAfterMs = limiter.take(bucketKey(scope, bucketIdentity(config, request)));
    if (retryAfterMs === undefined) return;

    onReject?.(scope);
    throw new ApiError(
      429,
      "rate_limit_error",
      `Rate limit exceeded: at most ${config.rateLimitRpm} requests per minute per API key. ` +
        `Retry in ${Math.ceil(retryAfterMs / 1000)}s.`,
      { code: "rate_limit_exceeded", retryAfterMs },
    );
  };
}