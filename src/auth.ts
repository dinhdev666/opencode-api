/**
 * API-key authentication.
 *
 * Keys come from `OPENCODE_API_KEYS` (comma separated) or `OPENCODE_API_KEY`.
 * When neither is set the gateway falls back to the built-in development key
 * `sk-dummy-123` (see `DEFAULT_API_KEY`), so it works immediately after install.
 *
 * Three transport styles are accepted so that OpenAI, Anthropic and Azure-style
 * clients all work without configuration:
 *   - `Authorization: Bearer <key>`
 *   - `x-api-key: <key>`
 *   - `Authorization: Basic <base64(key:)>` (key as the username, empty password)
 *
 * The Basic form is exactly the documented one: a non-empty username and an
 * empty password. `base64(<key>)` without the colon and `base64(user:password)`
 * are not credentials this gateway accepts, so an intermediary that injects a
 * foreign `Authorization: Basic` header cannot have its password compared
 * against the gateway key list.
 *
 * A scheme-less `Authorization` value is rejected: it is not one of the three
 * documented transports, and accepting it reinterpreted any foreign scheme as a
 * credential. Query-string keys are deliberately not supported either: request
 * URLs are logged.
 *
 * When `OPENCODE_ADMIN_API_KEYS` is non-empty, `/admin` and `/admin/*` accept
 * only one of those keys; every other route keeps accepting a general key.
 * Failed attempts are charged to an always-on limiter and audited at `warn`,
 * so credential guessing is neither free nor invisible.
 */
import { createHash, timingSafeEqual } from "node:crypto";
import type { FastifyReply, FastifyRequest } from "fastify";
import type { Config } from "./config.js";
import { ApiError } from "./errors.js";
import { chargeFailedAuth, type RateLimiters } from "./http/rateLimit.js";

const PUBLIC_PATHS = new Set(["/", "/health", "/ready", "/healthz"]);

/**
 * Canonical path of a request URL: the query string is dropped, repeated
 * separators are collapsed and a trailing slash is removed; `/` stays `/`.
 *
 * The router treats `/metrics/` and `//metrics` as distinct (unmatched) paths,
 * so without canonicalisation an anonymous caller could tell whether `/metrics`
 * is public from the status code of a differently spelled URL. Every
 * public-path and `/metrics` comparison goes through this function instead.
 */
export function canonicalPath(url: string): string {
  const raw = url.split("?")[0] ?? "";
  const collapsed = raw.replace(/\/{2,}/g, "/").replace(/\/+$/, "");
  return collapsed === "" ? "/" : collapsed;
}

/** Per-request memo of `requestPath`, keyed by the request object. */
const requestPaths = new WeakMap<FastifyRequest, string>();

/**
 * Path of a request URL, ignoring the query string and normalising spelling.
 *
 * Memoised per request: both the authenticator and the rate limiter ask for it,
 * and canonicalisation runs two regular-expression passes.
 */
export function requestPath(request: FastifyRequest): string {
  const memo = requestPaths.get(request);
  if (memo !== undefined) return memo;
  const path = canonicalPath(request.url);
  requestPaths.set(request, path);
  return path;
}

/** True for the routes that never require a credential. */
export function isPublicPath(path: string): boolean {
  return PUBLIC_PATHS.has(path);
}

/**
 * Path a request is classified by: what the router will actually dispatch.
 *
 * `request.url` keeps the bytes the caller sent, while Fastify's router matches
 * on the percent-decoded path. Classifying on the raw URL let `/%61dmin/config`
 * be authenticated as a general route (and charged to the api rate-limit bucket)
 * while the dispatcher still ran `GET /admin/config`, so a general key reached
 * every admin route. `request.routeOptions.url` is the matched route pattern and
 * is populated before the `onRequest` hooks run, so it cannot disagree with the
 * dispatcher; a request that matched no route (a 404 on its way to the
 * not-found handler) falls back to the canonical raw path.
 */
export function classifyPath(request: FastifyRequest): string {
  const route = request.routeOptions?.url;
  if (typeof route === "string" && route.length > 0) return route;
  return requestPath(request);
}

/**
 * API key extraction.
 *
 * Keys are accepted as `Authorization: Bearer <key>`, `x-api-key: <key>` or
 * `Authorization: Basic base64(<key>:)` — the key as the username with an empty
 * password. Any other `Authorization` value — including a bare key with no
 * scheme — is rejected, so a foreign scheme is never reinterpreted as a
 * credential. Query-string keys are deliberately not supported: request URLs are
 * logged and end up in proxy access logs.
 *
 * The result is memoised per request (see `presentedKeys`), because both the
 * authenticator and the rate limiter need it and decoding Basic base64 twice per
 * request is needless work.
 */
export function extractApiKey(request: FastifyRequest): string | undefined {
  const memo = presentedKeys.get(request);
  if (memo !== undefined) return memo.value;

  const value = readApiKey(request);
  presentedKeys.set(request, { value });
  return value;
}

/** Per-request memo of `extractApiKey`, keyed by the request object. */
const presentedKeys = new WeakMap<FastifyRequest, { value: string | undefined }>();

/** Per-request non-reversible caller identity for usage accounting. */
const callerFingerprints = new WeakMap<FastifyRequest, string>();

/** Stable, non-reversible fingerprint of a configured credential. */
function fingerprintCredential(value: string): string {
  return createHash("sha256").update(value, "utf8").digest("hex").slice(0, 16);
}

/**
 * Accounting identity for an authenticated request.
 *
 * Anonymous mode uses one shared bucket; otherwise the fingerprint identifies a
 * configured key without retaining or exposing the raw credential.
 */
export function requestKeyFingerprint(request: FastifyRequest): string {
  return callerFingerprints.get(request) ?? "anonymous";
}

function readApiKey(request: FastifyRequest): string | undefined {
  const authorization = request.headers.authorization;
  if (typeof authorization === "string" && authorization.length > 0) {
    const [scheme, ...rest] = authorization.split(" ");
    const value = rest.join(" ").trim();
    const normalised = scheme?.toLowerCase();
    if (normalised === "bearer" && value) return value;
    if (normalised === "basic" && value) {
      // `Buffer.from(value, "base64")` never throws: it skips what it cannot
      // decode, so there is no error path to catch here.
      const decoded = Buffer.from(value, "base64").toString("utf8");
      const separator = decoded.indexOf(":");
      // The documented form is `base64(<key>:)`: a non-empty username and an
      // empty password. A colon-less value or a password is not a credential from
      // this transport — but it must not *shadow* the other one either: an
      // intermediary that injects a foreign `Authorization` header used to make a
      // correct `x-api-key` unusable, because the early return skipped it. An
      // unusable value now falls through to `x-api-key`, and the credential is
      // still verified against the same digest list.
      if (separator > 0 && separator === decoded.length - 1) return decoded.slice(0, separator);
    }
  }

  const headerKey = request.headers["x-api-key"];
  if (typeof headerKey === "string" && headerKey.length > 0) return headerKey;
  if (Array.isArray(headerKey) && headerKey[0]) return headerKey[0];

  return undefined;
}

/**
 * Fixed-width digest of a credential.
 *
 * Comparing digests instead of the raw strings keeps `timingSafeEqual` on equal
 * length inputs, so neither the key length nor the position of a matching key is
 * observable through the comparison.
 */
function digest(value: string): Buffer {
  return createHash("sha256").update(value, "utf8").digest();
}

/**
 * Digests of the configured keys, memoised per `Config`.
 *
 * `loadConfig()` freezes the key arrays and a `Config` is long-lived, so the N
 * configured digests are built once per configuration instead of once per
 * request. `WeakMap` keeps a replaced configuration collectable, the idiom
 * already used by `requestPaths` and by `keySets` in `http/rateLimit.ts`.
 */
const apiKeyDigests = new WeakMap<Config, readonly Buffer[]>();
const adminKeyDigests = new WeakMap<Config, readonly Buffer[]>();
/** The single metrics token, memoised like the key lists. */
const metricsTokenDigests = new WeakMap<Config, Buffer>();

function configuredDigests(
  cache: WeakMap<Config, readonly Buffer[]>,
  config: Config,
  keys: readonly string[],
): readonly Buffer[] {
  const memo = cache.get(config);
  if (memo !== undefined) return memo;
  const digests = keys.map((key) => digest(key));
  cache.set(config, digests);
  return digests;
}

/**
 * Compare a presented digest against every configured digest.
 *
 * Every entry is evaluated, over equal-width SHA-256 digests: a short-circuiting
 * `some`/`find` would stop at the matching key and leak its position through the
 * timing profile. The presented value is digested once, before this loop.
 */
function matchesAnyDigest(candidate: Buffer, expected: readonly Buffer[]): boolean {
  let matched = false;
  for (const configured of expected) {
    if (timingSafeEqual(configured, candidate)) matched = true;
  }
  return matched;
}

export function isAuthorized(config: Config, presented: string | undefined): boolean {
  if (config.allowNoAuth) return true;
  if (config.apiKeys.length === 0) return false;
  if (!presented) return false;
  return matchesAnyDigest(digest(presented), configuredDigests(apiKeyDigests, config, config.apiKeys));
}

/** True for `/admin` and every route below it. */
function isAdminPath(path: string): boolean {
  return path === "/admin" || path.startsWith("/admin/");
}

/**
 * True when the presented credential may use `/admin` and `/admin/*`.
 *
 * With `OPENCODE_ADMIN_API_KEYS` unset the general key list applies, so the
 * tier is opt-in and nothing changes. When it is set, only a key from that list
 * is accepted. `OPENCODE_ALLOW_NO_AUTH` still applies: turning authentication
 * off deliberately turns the tier off with it.
 */
export function isAdminAuthorized(config: Config, presented: string | undefined): boolean {
  if (config.allowNoAuth) return true;
  if (config.adminApiKeys.length === 0) return isAuthorized(config, presented);
  if (!presented) return false;
  // As in `isAuthorized`, every key is evaluated without short-circuiting and the
  // configured digests come from the per-Config memo.
  return matchesAnyDigest(digest(presented), configuredDigests(adminKeyDigests, config, config.adminApiKeys));
}

/**
 * True when the presented credential is the dedicated metrics scrape token.
 *
 * The comparison is timing-safe and happens **before** the `metricsPublic`
 * bypass, so configuring the token makes `/metrics` authenticated again even if
 * the endpoint was made public earlier.
 */
function isMetricsToken(config: Config, presented: string | undefined): boolean {
  if (config.metricsToken === undefined || presented === undefined) return false;
  // The configured token is digested once per `Config`, not once per scrape: it
  // was the only credential set without the per-Config memo.
  let expected = metricsTokenDigests.get(config);
  if (expected === undefined) {
    expected = digest(config.metricsToken);
    metricsTokenDigests.set(config, expected);
  }
  return timingSafeEqual(expected, digest(presented));
}

function unauthorized(message?: string): ApiError {
  return ApiError.unauthorized(
    message ??
      "Missing or invalid API key. Send it as `Authorization: Bearer <key>`, `x-api-key: <key>`, " +
        "or `Authorization: Basic <base64(key:)>`.",
  );
}

/**
 * Reject an attempt: charge the failed-auth limiter first, then hand back the
 * 401 to throw. The caller throws, so the type checker sees a rejecting path.
 */
function authRejection(limiters: RateLimiters, request: FastifyRequest, message?: string): ApiError {
  // Charged only on the failure path, so a valid credential never spends this
  // budget; a drained bucket answers 429 instead of another 401.
  chargeFailedAuth(limiters, request);
  return unauthorized(message);
}

/**
 * Fastify `onRequest` hook enforcing authentication.
 *
 * It is registered as `onRequest` so an anonymous caller is rejected before
 * Fastify buffers and parses the body (up to `bodyLimitBytes` per connection).
 *
 * When `OPENCODE_ADMIN_API_KEYS` is configured, `/admin` and `/admin/*` require
 * one of those keys and reject a general key. Every failed attempt is charged to
 * the always-on failed-auth limiter, which answers 429 once the caller has spent
 * its burst — so guessing costs something even when `OPENCODE_RATE_LIMIT_RPM=0`.
 */
export function requireApiKey(config: Config, limiters: RateLimiters) {
  return async function authenticate(request: FastifyRequest, _reply: FastifyReply): Promise<void> {
    // The matched route, not the raw URL: see `classifyPath`.
    const path = classifyPath(request);
    if (isPublicPath(path)) return;

    const presented = extractApiKey(request);
    const adminPath = isAdminPath(path);

    if (adminPath) {
      if (isAdminAuthorized(config, presented)) return;
      throw authRejection(
        limiters,
        request,
        "Missing or invalid admin API key. /admin/* requires a key from OPENCODE_ADMIN_API_KEYS.",
      );
    }

    const metricsRead = path === "/metrics" && (request.method === "GET" || request.method === "HEAD");
    if (metricsRead) {
      // A configured scrape token is checked first, so it works even when the
      // endpoint is public and never requires handing a scraper a general key.
      if (isMetricsToken(config, presented)) return;
      if (config.metricsToken !== undefined) {
        // With a token configured the endpoint is never anonymous; a general
        // API key is still accepted.
        if (!isAuthorized(config, presented)) throw authRejection(limiters, request);
        return;
      }
      if (config.metricsPublic) return;
      if (!isAuthorized(config, presented)) throw authRejection(limiters, request);
      return;
    }

    if (!isAuthorized(config, presented)) throw authRejection(limiters, request);
    if (config.allowNoAuth) callerFingerprints.set(request, "anonymous");
    else if (presented !== undefined) callerFingerprints.set(request, `key:${fingerprintCredential(presented)}`);
  };
}
