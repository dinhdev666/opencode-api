/**
 * In-process token-bucket rate limiting.
 *
 * One bucket per authenticated API key (never the raw key: only a SHA-256 hash
 * is retained) plus one bucket per client address for credential-less callers
 * (never the raw address either). The limiter runs as an `onRequest` hook beside
 * `requireApiKey`, `/admin/*` gets its own bucket so operator traffic cannot be
 * starved by completion traffic, and two always-on buckets charge failed
 * authentication — one per client address, one global ceiling — so credential
 * guessing is neither free nor invisible.
 *
 * The bucket map is bounded: an anonymous deployment cannot let a spoofed or
 * rotating client address grow it without limit.
 *
 * There is no distributed state: every gateway instance limits on its own. That
 * is deliberate — no new runtime dependency and no shared store.
 */
import { createHash } from "node:crypto";
import type { FastifyReply, FastifyRequest } from "fastify";
import { classifyPath, extractApiKey, isPublicPath, requestKeyFingerprint } from "../auth.js";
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
 * At the cap an idle (fully refilled) bucket is dropped first, then the least
 * recently used one; the evicted caller starts with a full bucket again, which is
 * the accepted trade-off for a bounded fairness map.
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
  #evictions = 0;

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

  /** Configured sustained requests per minute; `0` when disabled. */
  get rpm(): number {
    return this.#rpm;
  }

  /** Number of live buckets, for tests and diagnostics. */
  get size(): number {
    return this.#buckets.size;
  }

  /** Buckets removed to stay under the cap, for tests and diagnostics. */
  get evictions(): number {
    return this.#evictions;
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
      // Make room before inserting so the idle pass can never select the bucket
      // being created (it starts full, but its token is about to be consumed).
      if (this.#buckets.size >= this.#maxBuckets) this.#evict(now, refillPerMs, this.#maxBuckets - 1);
      bucket = { tokens: this.#burst, refreshedAt: now };
      this.#buckets.set(key, bucket);
    } else {
      const elapsed = Math.max(0, now - bucket.refreshedAt);
      bucket.tokens = Math.min(this.#burst, bucket.tokens + elapsed * refillPerMs);
      bucket.refreshedAt = now;
      // Delete and reinsert to move a used bucket to the newest `Map` position:
      // `Map` iteration order is then least-recently-used first, so a long-lived
      // active caller is no longer the first eviction candidate.
      this.#buckets.delete(key);
      this.#buckets.set(key, bucket);
    }

    if (bucket.tokens >= 1) {
      bucket.tokens -= 1;
      return undefined;
    }
    return Math.max(1, Math.ceil((1 - bucket.tokens) / refillPerMs));
  }

  /**
   * Bring the bucket map back under its cap.
   *
   * A fully refilled bucket carries no state worth keeping (a fresh bucket would
   * start with the same capacity), so those are dropped first — oldest first.
   * Only then does the least recently used bucket go. This keeps a rotating
   * address space from evicting an actively limited caller while stale buckets
   * that would reset to full anyway remain.
   */
  #evict(now: number, refillPerMs: number, target: number): void {
    for (const [key, bucket] of this.#buckets) {
      if (this.#buckets.size <= target) return;
      const elapsed = Math.max(0, now - bucket.refreshedAt);
      const tokens = Math.min(this.#burst, bucket.tokens + elapsed * refillPerMs);
      if (tokens >= this.#burst) {
        this.#buckets.delete(key);
        this.#evictions += 1;
      }
    }
    for (const key of this.#buckets.keys()) {
      if (this.#buckets.size <= target) return;
      this.#buckets.delete(key);
      this.#evictions += 1;
    }
  }
}

/** Hash a bucket identity so neither a raw API key nor a client address is retained. */
function bucketKey(scope: string, identity: string): string {
  return createHash("sha256").update(`${scope}\u0000${identity}`).digest("hex");
}

/**
 * Bucket identity for the failed-authentication limiter: the client address,
 * hashed and never the presented credential, which must not reach any state.
 */
function authBucketKey(request: FastifyRequest): string {
  const address = request.ip.length > 0 ? request.ip : "unknown";
  return bucketKey("auth", `ip:${address}`);
}

/** Failed-authentication floor: never below 60 requests/minute, burst 10. */
const AUTH_RATE_LIMIT_MIN_RPM = 60;
const AUTH_RATE_LIMIT_MIN_BURST = 10;

/**
 * Global failed-authentication ceiling.
 *
 * The per-address bucket is the primary control, but behind a reverse proxy with
 * `OPENCODE_TRUST_PROXY=false` (the default) every caller resolves to the proxy
 * address, so all callers share one bucket. This second, much higher bucket
 * bounds the aggregate failed-auth work an attacker can trigger without letting a
 * single address lock the deployment out: it is only reached after the shared
 * per-address bucket has been drained many times over.
 */
const AUTH_GLOBAL_RATE_LIMIT_RPM = 6_000;
const AUTH_GLOBAL_RATE_LIMIT_BURST = 600;

/** Bucket identity of the global failed-authentication ceiling. */
const AUTH_GLOBAL_BUCKET = bucketKey("auth", "global");

/** Anonymous `/metrics` floor: 60 scrapes/minute, burst 10, per client address. */
const METRICS_RATE_LIMIT_RPM = 60;
const METRICS_RATE_LIMIT_BURST = 10;

/**
 * Identity a request is bucketed on.
 *
 * A configured API key gets its own bucket. Every other caller — that is, any
 * caller in a deployment with `OPENCODE_ALLOW_NO_AUTH=true` — is bucketed by
 * `request.ip`, which follows `x-forwarded-for`.
 *
 * That makes the bucket only as trustworthy as `OPENCODE_TRUST_PROXY`:
 * `true` (or a hop count) trusts headers the caller can forge, so a spoofed
 * value mints a fresh bucket per request and the limit stops applying. Use the
 * documented IP/CIDR list, which only resolves the client address through a
 * declared proxy, when this limiter must be a control rather than a courtesy.
 * Caller-supplied headers are never read directly.
 */
function bucketIdentity(request: FastifyRequest, keySet: ReadonlySet<string>): string {
  const presented = extractApiKey(request);
  if (presented !== undefined && keySet.has(presented)) return `key:${presented}`;
  return `ip:${request.ip.length > 0 ? request.ip : "unknown"}`;
}

/**
 * A `Set` view of every accepted credential for the hot-path membership test.
 *
 * `Config` objects are immutable in practice and long-lived, so the set is built
 * once per configuration instead of scanning the arrays on every request.
 *
 * `OPENCODE_ADMIN_API_KEYS` and `OPENCODE_METRICS_TOKEN` are accepted credentials
 * too: leaving them out made a dedicated admin key fall back to the `ip:` bucket,
 * so two operators behind one NAT shared one admin bucket while a single key
 * multiplied its quota by rotating source addresses. The documentation calls this
 * a per-key bucket.
 */
const keySets = new WeakMap<Config, ReadonlySet<string>>();

function configuredKeySet(config: Config): ReadonlySet<string> {
  const memo = keySets.get(config);
  if (memo !== undefined) return memo;
  const set = new Set<string>([...config.apiKeys, ...config.adminApiKeys]);
  if (config.metricsToken !== undefined) set.add(config.metricsToken);
  keySets.set(config, set);
  return set;
}

/** Bucket an `onReject` report came from. */
export type RateLimitScope = "api" | "admin" | "metrics" | "auth" | "auth_global";

/** Limiter set wired into the request lifecycle. */
export interface RateLimiters {
  readonly api: TokenBucketLimiter;
  readonly admin: TokenBucketLimiter;
  /**
   * Always-on limiter for failed authentication.
   *
   * Unrelated to `OPENCODE_RATE_LIMIT_RPM=0` (which keeps meaning "no request
   * limiter"): credential guessing must cost something even in a deployment
   * that throttles nothing else.
   */
  readonly auth: TokenBucketLimiter;
  /**
   * Always-on global ceiling for failed authentication.
   *
   * Bounds the aggregate failed-auth work across every address, so a single
   * shared per-address bucket (the reverse-proxy case) cannot be drained into a
   * full lockout nor left unbounded.
   */
  readonly authGlobal: TokenBucketLimiter;
  /**
   * Always-on bucket for an anonymous `/metrics` scrape.
   *
   * `OPENCODE_METRICS_PUBLIC=true` with the default `OPENCODE_RATE_LIMIT_RPM=0`
   * made the scrape endpoint completely unthrottled, because the request limiter
   * is disabled by configuration. The documented behaviour is that an anonymous
   * scrape loop is throttled too, so this bucket is charged whenever the endpoint
   * is public and no token is configured.
   */
  readonly metrics: TokenBucketLimiter;
  /**
   * Per-key limiter overrides from `OPENCODE_KEY_POLICIES`, keyed by caller
   * fingerprint (`key:<16 hex>`).
   *
   * A key with an entry here is charged to its own limiter instead of `api`,
   * so one tenant's tighter or looser budget cannot spend another's bucket.
   * Empty when no policy sets `rpm` or `burst`.
   */
  readonly keyPolicies: ReadonlyMap<string, TokenBucketLimiter>;
  /**
   * Observer for every request a limiter answered with a `429`.
   *
   * `chargeFailedAuth()` uses it for the auth buckets, which have no other
   * metric: that throttle is only reachable from `requireApiKey()` and from the
   * framework rejection path, neither of which reports a scope of its own.
   * Wired by `src/server.ts` to `rate_limit_rejections_total{scope}`.
   */
  readonly onReject?: (scope: RateLimitScope) => void;
}

export function createRateLimiters(
  config: Config,
  now?: () => number,
  onReject?: (scope: RateLimitScope) => void,
): RateLimiters {
  const clock = now ? { now } : {};
  const options = { rpm: config.rateLimitRpm, burst: config.rateLimitBurst, ...clock };
  const authRpm = Math.max(config.rateLimitRpm, AUTH_RATE_LIMIT_MIN_RPM);
  // The anonymous scrape budget is independent of the request limiter, with the
  // documented 60 rpm floor as a hard lower bound: a non-zero override raises the
  // budget (or sets it to the floor) but can never disable the always-on control.
  const metricsRpm = Math.max(config.metricsRateLimitRpm, METRICS_RATE_LIMIT_RPM);
  const keyPolicies = new Map<string, TokenBucketLimiter>();
  for (const [fingerprint, policy] of Object.entries(config.keyPolicies ?? {})) {
    // A policy without either rate-limit field leaves this caller on the
    // global limiter. `rpm: 0` means "inherit", never "disable": a policy can
    // tighten or raise a budget but cannot switch the deployment control off.
    if (policy.rpm === undefined && policy.burst === undefined) continue;
    const rpm = policy.rpm !== undefined && policy.rpm > 0 ? policy.rpm : config.rateLimitRpm;
    if (rpm <= 0) continue;
    const burst =
      policy.burst !== undefined && policy.burst > 0
        ? policy.burst
        : policy.rpm !== undefined
          ? 0
          : config.rateLimitBurst;
    keyPolicies.set(fingerprint, new TokenBucketLimiter({ rpm, burst, ...clock }));
  }
  return {
    api: new TokenBucketLimiter(options),
    admin: new TokenBucketLimiter(options),
    auth: new TokenBucketLimiter({
      rpm: authRpm,
      burst: Math.max(derivedBurst(authRpm), AUTH_RATE_LIMIT_MIN_BURST),
      ...clock,
    }),
    authGlobal: new TokenBucketLimiter({
      rpm: Math.max(authRpm, AUTH_GLOBAL_RATE_LIMIT_RPM),
      burst: Math.max(derivedBurst(AUTH_GLOBAL_RATE_LIMIT_RPM), AUTH_GLOBAL_RATE_LIMIT_BURST),
      ...clock,
    }),
    metrics: new TokenBucketLimiter({
      rpm: metricsRpm,
      burst: metricsRpm === METRICS_RATE_LIMIT_RPM ? METRICS_RATE_LIMIT_BURST : derivedBurst(metricsRpm),
      ...clock,
    }),
    keyPolicies,
    ...(onReject === undefined ? {} : { onReject }),
  };
}

/**
 * Requests the failed-authentication limiter answered with a `429`.
 *
 * A `WeakSet`, so nothing keeps a request (or its headers) alive and no
 * credential is retained. The classification only feeds the audit line: the wire
 * response is unchanged.
 */
const authRateLimited = new WeakSet<FastifyRequest>();

/**
 * True when `chargeFailedAuth` throttled this request instead of answering `401`.
 *
 * The error handler uses it to keep a sustained guessing flood auditable at
 * `warn`: a `429` is neither `>= 500` nor `401`, so without this marker the
 * rejections that follow a drained failed-auth bucket fall to `debug` and
 * disappear at the default `info` level.
 */
export function wasAuthRateLimited(request: FastifyRequest): boolean {
  return authRateLimited.has(request);
}

/**
 * Charge the failed-authentication buckets, calling it once per rejected request.
 *
 * Called only on the failure path, so a valid credential never spends this
 * budget, and it reuses the bounded bucket map (see `MAX_RATE_LIMIT_BUCKETS`)
 * so an attacker rotating source addresses cannot grow it without limit.
 *
 * Two buckets are charged: the per-address one, which is the control that keeps
 * one noisy host from spending everyone else's budget, and a much higher global
 * one, which bounds aggregate failed-auth work when every caller shares a single
 * address (the default `OPENCODE_TRUST_PROXY=false` behind a proxy).
 */
export function chargeFailedAuth(limiters: RateLimiters, request: FastifyRequest): void {
  const retryAfterMs = limiters.auth.take(authBucketKey(request));
  if (retryAfterMs === undefined) {
    // The per-address budget is spent by this caller only; the global ceiling is
    // what stops aggregate guessing, and it answers 429 for everyone once spent.
    const globalRetryAfterMs = limiters.authGlobal.take(AUTH_GLOBAL_BUCKET);
    if (globalRetryAfterMs === undefined) return;
    authRateLimited.add(request);
    // Metered here, not by the caller: the throttle is the rejection, and the
    // credential-guessing control otherwise had no series anywhere. The global
    // ceiling reports the bucket that actually rejected, so an operator can tell
    // a single noisy address from a deployment-wide guessing flood.
    limiters.onReject?.("auth_global");
    const globalSeconds = Math.ceil(globalRetryAfterMs / 1000);
    throw new ApiError(
      429,
      "rate_limit_error",
      `Too many rejected authentication attempts across all addresses. Retry in ${globalSeconds}s.`,
      { code: "rate_limit_exceeded", retryAfterMs: globalRetryAfterMs },
    );
  }
  authRateLimited.add(request);
  limiters.onReject?.("auth");
  throw new ApiError(
    429,
    "rate_limit_error",
    `Too many rejected authentication attempts from this address. Retry in ${Math.ceil(retryAfterMs / 1000)}s.`,
    { code: "rate_limit_exceeded", retryAfterMs },
  );
}

/**
 * Build the rate-limiting `onRequest` hook.
 *
 * Liveness probes and preflight requests are exempt; `/admin/*` uses the admin
 * bucket, and `/metrics` is charged to the api bucket like any other route so an
 * anonymous scrape loop cannot walk the whole registry for free. Authenticated
 * callers are bucketed per configured key, every other caller per client address
 * (see `bucketIdentity`). A rejected request answers `429 rate_limit_error` with
 * the documented `retry-after` header (Fastify's error handler derives it from
 * `retryAfterMs`). A request that fails authentication is charged separately, to
 * `RateLimiters.auth`, before the 401 is thrown — see `chargeFailedAuth`.
 */
export function requireRateLimit(
  config: Config,
  limiters: RateLimiters,
  onReject?: (scope: RateLimitScope) => void,
) {
  const keySet = configuredKeySet(config);
  return async function rateLimit(request: FastifyRequest, _reply: FastifyReply): Promise<void> {
    // The matched route, so an encoded spelling of an admin path is charged to
    // the admin bucket exactly like the plain one (see `classifyPath`).
    const path = classifyPath(request);
    if (isPublicPath(path) || request.method === "OPTIONS") return;

    // `/metrics` stays charged even when the request limiter is disabled, but only
    // while the endpoint is anonymous: a configured token makes the scraper
    // accountable, and a credential-less deployment must not turn a public endpoint
    // into free CPU.
    //
    // The selection is driven by anonymity, never by the state of the api limiter.
    // Gating it on `!api.enabled` disabled the dedicated bucket in exactly the
    // configurations where the limiter *is* on: with a non-zero
    // `OPENCODE_RATE_LIMIT_RPM` an anonymous scrape was charged to the api bucket
    // (with its message and `scope="api"` label) and the documented 60 rpm / burst
    // 10 policy never applied.
    const presented = extractApiKey(request);
    const keyedCaller = presented !== undefined && keySet.has(presented);
    const metricsRead = path === "/metrics" && (request.method === "GET" || request.method === "HEAD");
    const anonymousMetrics =
      metricsRead && config.metricsPublic && config.metricsToken === undefined && !keyedCaller;
    const fingerprint = requestKeyFingerprint(request);
    const policyLimiter = anonymousMetrics ? undefined : limiters.keyPolicies.get(fingerprint);
    const policyActive = policyLimiter?.enabled === true;
    if (!limiters.api.enabled && !anonymousMetrics && !policyActive) return;

    // The scope names the bucket that is consulted, not just the path: the
    // anonymous `/metrics` bucket used to report itself as `api`, even though the
    // api limiter might be disabled and never see the request.
    const scope: RateLimitScope = anonymousMetrics
      ? "metrics"
      : path === "/admin" || path.startsWith("/admin/")
        ? "admin"
        : "api";
    const limiter = anonymousMetrics ? limiters.metrics : scope === "admin" ? limiters.admin : limiters.api;
    const usePolicy = policyActive && scope === "api";
    const retryAfterMs =
      usePolicy && policyLimiter !== undefined
        ? policyLimiter.take(bucketKey("policy", fingerprint))
        : limiter.take(bucketKey(scope, bucketIdentity(request, keySet)));
    if (retryAfterMs === undefined) return;

    onReject?.(scope);
    throw new ApiError(
      429,
      "rate_limit_error",
      anonymousMetrics
        ? `Rate limit exceeded: at most ${Math.max(config.metricsRateLimitRpm, METRICS_RATE_LIMIT_RPM)} anonymous scrapes ` +
            `per minute per client address. Retry in ${Math.ceil(retryAfterMs / 1000)}s.`
        : usePolicy
          ? `Rate limit exceeded: at most ${policyLimiter?.rpm ?? config.rateLimitRpm} requests per minute for this API key policy. ` +
              `Retry in ${Math.ceil(retryAfterMs / 1000)}s.`
          : `Rate limit exceeded: at most ${config.rateLimitRpm} requests per minute per API key. ` +
              `Retry in ${Math.ceil(retryAfterMs / 1000)}s.`,
      { code: "rate_limit_exceeded", retryAfterMs },
    );
  };
}
