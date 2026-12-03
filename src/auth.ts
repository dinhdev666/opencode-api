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
 *   - `Authorization: Basic <base64(key:)>` (key as the username)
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
import { timingSafeEqual } from "node:crypto";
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

/** Path of a request URL, ignoring the query string and normalising spelling. */
export function requestPath(request: FastifyRequest): string {
  return canonicalPath(request.url);
}

/** True for the routes that never require a credential. */
export function isPublicPath(path: string): boolean {
  return PUBLIC_PATHS.has(path);
}

/**
 * API key extraction.
 *
 * Keys are accepted as `Authorization: Bearer <key>`, `x-api-key: <key>` or
 * `Authorization: Basic base64(<key>:)`. Any other `Authorization` value —
 * including a bare key with no scheme — is rejected, so a foreign scheme is
 * never reinterpreted as a credential. Query-string keys are deliberately not
 * supported: request URLs are logged and end up in proxy access logs.
 */
export function extractApiKey(request: FastifyRequest): string | undefined {
  const authorization = request.headers.authorization;
  if (typeof authorization === "string" && authorization.length > 0) {
    const [scheme, ...rest] = authorization.split(" ");
    const value = rest.join(" ").trim();
    const normalised = scheme?.toLowerCase();
    if (normalised === "bearer" && value) return value;
    if (normalised === "basic" && value) {
      try {
        const decoded = Buffer.from(value, "base64").toString("utf8");
        const [user, pass] = decoded.split(":");
        if (user && user.length > 0) return user;
        if (pass && pass.length > 0) return pass;
      } catch {
        return undefined;
      }
    }
  }

  const headerKey = request.headers["x-api-key"];
  if (typeof headerKey === "string" && headerKey.length > 0) return headerKey;
  if (Array.isArray(headerKey) && headerKey[0]) return headerKey[0];

  return undefined;
}

function safeEqual(left: string, right: string): boolean {
  const a = Buffer.from(left, "utf8");
  const b = Buffer.from(right, "utf8");
  if (a.length !== b.length) {
    // Still perform a comparison to keep the timing profile flat.
    timingSafeEqual(a, a);
    return false;
  }
  return timingSafeEqual(a, b);
}

export function isAuthorized(config: Config, presented: string | undefined): boolean {
  if (config.allowNoAuth) return true;
  if (config.apiKeys.length === 0) return false;
  if (!presented) return false;
  return config.apiKeys.some((key) => safeEqual(key, presented));
}

/** True for `/admin` and every route below it. */
export function isAdminPath(path: string): boolean {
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
  return config.adminApiKeys.some((key) => safeEqual(key, presented));
}

/**
 * True when the presented credential is the dedicated metrics scrape token.
 *
 * The comparison is timing-safe and happens **before** the `metricsPublic`
 * bypass, so configuring the token makes `/metrics` authenticated again even if
 * the endpoint was made public earlier.
 */
export function isMetricsToken(config: Config, presented: string | undefined): boolean {
  if (config.metricsToken === undefined || presented === undefined) return false;
  return safeEqual(config.metricsToken, presented);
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
    const path = requestPath(request);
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

    if (path === "/metrics") {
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
  };
}