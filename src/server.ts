/**
 * Fastify application assembly.
 */
import { randomUUID } from "node:crypto";
import type { IncomingHttpHeaders } from "node:http";
import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from "fastify";
import { registerOpenAiChatRoutes } from "./adapter/openai/chat.js";
import { registerOpenAiCompletionRoutes } from "./adapter/openai/completions.js";
import { registerOpenAiEmbeddingRoutes } from "./adapter/openai/embeddings.js";
import { registerOpenAiInputTokenRoutes } from "./adapter/openai/inputTokens.js";
import { registerOpenAiModelRoutes } from "./adapter/openai/models.js";
import { registerOpenAiResponsesRoutes } from "./adapter/openai/responses.js";
import { registerAnthropicCountTokenRoutes } from "./adapter/anthropic/countTokens.js";
import { registerAnthropicMessageRoutes } from "./adapter/anthropic/messages.js";
import { classifyPath, isPublicPath, requestKeyFingerprint, requireApiKey } from "./auth.js";
import type { AppContext } from "./context.js";
import type { Config } from "./config.js";
import { ApiError, toAnthropicError, toApiError, toOpenAiError } from "./errors.js";
import {
  chargeFailedAuth,
  createRateLimiters,
  requireRateLimit,
  wasAuthRateLimited,
  type RateLimitScope,
} from "./http/rateLimit.js";
import { applyRequestTimeout, armBodyDeadline, clearBodyDeadline } from "./http/timeout.js";
import { IdempotencyStore } from "./http/idempotency.js";
import { registerAdminRoutes } from "./routes/admin.js";
import { registerHealthRoutes } from "./routes/health.js";
import { registerMetricsRoutes } from "./routes/metrics.js";
import { isRecord } from "./util.js";
import { SERVICE_NAME, VERSION } from "./version.js";

/**
 * The two paths the Anthropic surface serves.
 *
 * Compared exactly, not by prefix: an unmatched `/v1/messagesfoo` must be
 * answered with the OpenAI error shape, like every other unmatched route.
 */
const ANTHROPIC_SURFACE_PATHS: ReadonlySet<string> = new Set(["/v1/messages", "/v1/messages/count_tokens"]);

/** Model-executing POST routes rejected while the instance is draining. */
const MODEL_EXECUTING_PATHS: ReadonlySet<string> = new Set([
  "/v1/chat/completions",
  "/v1/responses",
  "/v1/completions",
  "/v1/messages",
]);

/**
 * True when a request target the router never matched belongs to the Anthropic
 * surface.
 *
 * `classifyPath()` reads the matched route and falls back to the raw path, so for
 * `/v1/messages/%FF` — a path Fastify rejects as a bad URL — the exact-set
 * comparison in `isAnthropicSurface()` misses and the rejection used the OpenAI
 * envelope. A canonical target that starts the surface's path segment is the
 * Anthropic surface; `/v1/messagesfoo` is not, and keeps the OpenAI shape.
 */
function isAnthropicTarget(rawUrl: string | undefined): boolean {
  if (typeof rawUrl !== "string") return false;
  const path = rawUrl.split("?")[0] ?? "";
  for (const surface of ANTHROPIC_SURFACE_PATHS) {
    if (path === surface || path.startsWith(`${surface}/`)) return true;
  }
  return false;
}

function isAnthropicSurface(request: FastifyRequest): boolean {
  // `classifyPath` prefers the matched route, so an encoded spelling of
  // `/v1/messages` gets the Anthropic error envelope the dispatcher will use.
  return ANTHROPIC_SURFACE_PATHS.has(classifyPath(request));
}

/**
 * Union of an existing `vary` value and `value`.
 *
 * The CORS hook must not drop a `vary` another hook or route already set:
 * overwriting it would let a cache serve a cross-origin response to a caller that
 * never sent `Origin`.
 */
export function appendVary(existing: string | number | string[] | undefined, value: string): string {
  const current: string[] = [];
  const append = (raw: string): void => {
    for (const part of raw.split(",")) {
      const trimmed = part.trim();
      if (trimmed.length === 0) continue;
      if (current.some((entry) => entry.toLowerCase() === trimmed.toLowerCase())) continue;
      current.push(trimmed);
    }
  };
  if (Array.isArray(existing)) for (const entry of existing) append(String(entry));
  else if (typeof existing === "string") append(existing);
  else if (typeof existing === "number") append(String(existing));
  append(value);
  return current.join(", ");
}

/**
 * Characters a caller-supplied request id may contain.
 *
 * The value ends up in response headers and in every log line for the request,
 * so anything outside this set (or longer than 128 characters) is replaced by a
 * generated id instead of being echoed.
 */
const REQUEST_ID_PATTERN = /^[A-Za-z0-9._:-]{1,128}$/;

/** Use the caller's `x-request-id` when it is safe, otherwise generate one. */
function resolveRequestId(headers: IncomingHttpHeaders): string {
  const header = headers["x-request-id"];
  const value = Array.isArray(header) ? header[0] : header;
  return typeof value === "string" && REQUEST_ID_PATTERN.test(value) ? value : randomUUID();
}

/**
 * `Config.trustProxy` in the shape Fastify actually honours.
 *
 * Fastify's option parser only understands a boolean, a string (or string
 * list) of addresses/CIDRs and a function — a *number* is not one of its cases
 * and is silently dropped, which would make `OPENCODE_TRUST_PROXY=2` trust
 * nothing at all. A hop count is therefore compiled into the function form,
 * where hop `0` is the immediate peer, so `hop < hops` trusts exactly the
 * configured number of proxies.
 *
 * `true` means "trust every hop", and that is precisely the value that lets a
 * caller forge the address the rate limiter buckets on.
 */
function fastifyTrustProxy(
  value: Config["trustProxy"],
): boolean | string | string[] | ((address: string, hop: number) => boolean) {
  if (typeof value === "number") return (_address: string, hop: number): boolean => hop < value;
  // A readonly string list needs a copy: Fastify types its option as mutable.
  if (typeof value !== "boolean") return [...value];
  return value;
}

/** Remove a trailing `#variant` selector from a model reference. */
function stripModelVariant(reference: string): string {
  const hash = reference.indexOf("#");
  return (hash >= 0 ? reference.slice(0, hash) : reference).trim();
}

/**
 * Every reference a model name may resolve to: the name itself, then any alias
 * target chain (bounded, so a cyclic alias map cannot loop here).
 */
function modelReferenceForms(reference: string, aliases: Readonly<Record<string, string>> | undefined): string[] {
  const forms: string[] = [];
  let current = stripModelVariant(reference);
  for (let depth = 0; depth < 8; depth += 1) {
    if (current === "" || forms.includes(current)) break;
    forms.push(current);
    const target = aliases?.[current];
    if (target === undefined) break;
    current = stripModelVariant(target);
  }
  return forms;
}

/**
 * True when two model references name the same model under the gateway's
 * matching rules: exact canonical equality, or a bare id matching a
 * `provider/model` id. Two different explicit providers never match by bare id.
 */
function sameModelReference(left: string, right: string): boolean {
  if (left === right) return true;
  if (left.includes("/") && right.includes("/")) return false;
  const bare = (value: string): string => value.slice(value.lastIndexOf("/") + 1);
  return bare(left) === bare(right);
}

/** True when a per-key model allow-list admits the requested reference. */
function keyPolicyAllowsModel(
  allowed: readonly string[],
  requested: string,
  aliases: Readonly<Record<string, string>> | undefined,
): boolean {
  const requestedForms = modelReferenceForms(requested, aliases);
  const allowedForms = allowed.flatMap((entry) => modelReferenceForms(entry, aliases));
  return requestedForms.some((candidate) => allowedForms.some((entry) => sameModelReference(candidate, entry)));
}

export async function buildServer(ctx: AppContext): Promise<FastifyInstance> {
  /**
   * Replies whose HTTP metrics have already been recorded.
   *
   * Every request must be accounted for exactly once. Fastify runs the
   * `onResponse` hook when the response finishes, but a response whose socket is
   * destroyed first — a client that disconnects, an SSE stream the writer kills
   * on its drain deadline — never emits `finish`/`error`, so the `close` fallback
   * below covers that exit. Both exits share this guard, so a request that does
   * finish is never counted twice.
   */
  const accountedReplies = new WeakSet<FastifyReply>();
  const idempotency = new IdempotencyStore({ persistPath: ctx.config.idempotencyPath });
  /** Model-executing POSTs currently in flight, counted per caller fingerprint. */
  const activeModelRequests = new Map<string, number>();

  /** Record the counter and the duration histogram for one request exactly once. */
  const recordRequestMetrics = (
    reply: FastifyReply,
    labels: { method: string; route: string; status: string },
  ): void => {
    if (accountedReplies.has(reply)) return;
    accountedReplies.add(reply);
    try {
      ctx.metrics.httpRequests.inc(labels);
      const elapsed = reply.elapsedTime;
      if (Number.isFinite(elapsed)) ctx.metrics.httpDuration.observe(labels, elapsed / 1000);
    } catch {
      // Never fail a response over metrics. The `close` fallback runs outside a
      // request context, where a throw would become an uncaught exception.
    }
  };

  /**
   * Status for a request whose socket died before the response ended.
   *
   * A head that was already written carries the real status; without one the
   * caller never got a response, which is the documented `499`.
   */
  const closeStatus = (reply: FastifyReply): string =>
    reply.raw.headersSent ? String(reply.raw.statusCode) : "499";

  /**
   * Metric labels for a request the router never dispatched.
   *
   * A malformed request target (`/%FF`) is rejected before any route is matched,
   * and `frameworkErrors` already records that exit as `unmatched` / `400`. The
   * `close` fallback for a request whose socket died before headers was recorded
   * with whatever partial route label `routeOptions` happened to carry and the
   * `499` status, so the same class of "no route matched" traffic produced two
   * different series — and `499` also collides with the real 499 wire status
   * `docs/API.md` documents. Both exits now use the one sentinel pair.
   */
  const unmatchedLabels = (): { route: string; status: string } => ({ route: "unmatched", status: "400" });

  // Fastify parameterises `FastifyInstance` by the logger type; casting keeps
  // every route module on the default `FastifyInstance` type without leaking
  // pino's concrete `Logger` through the whole codebase.
  const app = Fastify({
    loggerInstance: ctx.log,
    bodyLimit: ctx.config.bodyLimitBytes,
    trustProxy: fastifyTrustProxy(ctx.config.trustProxy),
    // A malformed request target is rejected by the router *before* any
    // `onRequest` hook runs. Without this option Fastify answers its own raw
    // envelope (`{"error":"Bad Request","code":"FST_ERR_BAD_URL",…}`), so the
    // response lost `x-request-id`, CORS headers and the surface error shape, the
    // failed-auth limiter was never charged, no metric was observed, and — because
    // the body deadline is armed in the first hook — a caller could dribble a body
    // on a bad-URL connection forever. `frameworkErrors` runs inside a real
    // request/reply context, so the rest of the pipeline can be applied here.
    frameworkErrors: (error, request, reply) => {
      const status =
        error.statusCode !== undefined && error.statusCode >= 400 && error.statusCode < 500
          ? error.statusCode
          : 400;
      let apiError = new ApiError(status, "invalid_request_error", "The request could not be processed.", {
        // The framework code stays branchable; the framework message (which
        // quotes the raw target) does not become part of the error contract.
        code: error.code ?? "invalid_request",
      });
      // A target the router rejected never runs an `onRequest` hook, so neither
      // limiter saw it: a malformed-URL flood was answered `400` for free even
      // after the always-on failed-auth bucket was drained. Charge it here, and
      // let the throttle's own `429` win once the budget is spent.
      try {
        chargeFailedAuth(limiters, request);
      } catch (charge) {
        if (charge instanceof ApiError) apiError = charge;
      }
      try {
        armBodyDeadline(request, reply, ctx.config);
      } catch {
        /* the request context is minimal here; never fail the rejection itself */
      }
      reply.header("x-request-id", request.id);
      try {
        applyCorsHeaders(request, reply);
      } catch {
        /* header attachment is best effort on this path */
      }
      // Mirror the error handler's `retry-after`: `docs/API.md` promises the
      // header on every gateway 429, and this path renders its own response
      // instead of going through `setErrorHandler`.
      if (apiError.retryAfterMs !== undefined && apiError.retryAfterMs > 0) {
        reply.header("retry-after", String(Math.ceil(apiError.retryAfterMs / 1000)));
      }
      // No `onResponse` hook runs for a request the router rejected, so both the
      // counter and the duration observation are recorded here. `route` uses the
      // same `unmatched` sentinel the hook uses, so the label set stays bounded.
      recordRequestMetrics(reply, {
        method: request.method,
        route: "unmatched",
        status: String(apiError.status),
      });
      if (apiError.status === 401 || wasAuthRateLimited(request)) {
        request.log.warn(
          { requestId: request.id, method: request.method, route: "unmatched" },
          apiError.status === 401
            ? "request rejected: authentication failed"
            : "request rejected: authentication throttled",
        );
      } else {
        request.log.debug({ code: apiError.code }, "request rejected before routing");
      }
      // The generic reply type of a `frameworkErrors` callback has no route
      // schema to infer a payload from, so the shape is asserted here just like
      // the `FastifyInstance` cast below.
      const send = reply as unknown as {
        status(code: number): { send(payload: unknown): FastifyInstance };
      };
      return send
        .status(apiError.status)
        .send(isAnthropicSurface(request) || isAnthropicTarget(request.raw.url) ? toAnthropicError(apiError) : toOpenAiError(apiError));
    },
    // Correlate gateway logs with the caller's own trace id when it sends one.
    genReqId: (raw) => resolveRequestId(raw.headers),
    // Upstream calls are long; never let Fastify cut a streaming response short.
    // Fastify has no route-level timeout, so buffered routes get their bound per
    // request in the `preHandler` below (`http/timeout.ts`), while SSE keeps 0.
    requestTimeout: 0,
    connectionTimeout: 0,
    // Shutdown must not wait for an in-flight SSE stream to finish, and an
    // in-flight buffered completion must not be cut off either: `"idle"` lets
    // Fastify's `close()` release idle keep-alive sockets while active requests
    // keep running, so the deadline in `http/shutdown.ts` is what force-closes
    // the remainder (including hijacked SSE sockets) when it expires.
    forceCloseConnections: "idle",
  }) as unknown as FastifyInstance;

  // ------------------------------------------------------------- metrics ---
  // Fastify runs `onResponse` from the raw response's `finish`/`error` listeners,
  // so a response whose socket is destroyed before `end()` was never counted: a
  // client disconnect, an SSE stream the writer kills on its drain deadline and
  // every router rejection were invisible in `/metrics`. This `close` fallback
  // records that exit instead. It is the first `onRequest` hook so the listener
  // is armed before any rejecting hook can answer, and `recordRequestMetrics`
  // makes the two exits mutually exclusive so nothing is counted twice.
  app.addHook("onRequest", async (request, reply) => {
    reply.raw.once("close", () => {
      const route = request.routeOptions?.url;
      // A request the router never dispatched falls back to the same sentinel
      // pair `frameworkErrors` uses, instead of a partial label plus `499`.
      const labels =
        route !== undefined && route !== ""
          ? { method: request.method, route, status: closeStatus(reply) }
          : { method: request.method, ...unmatchedLabels() };
      recordRequestMetrics(reply, labels);
    });
  });

  // Every response — JSON, error and SSE alike — carries the request id.
  app.addHook("onRequest", async (request, reply) => {
    reply.header("x-request-id", request.id);
  });

  // ---------------------------------------------------------------- CORS ---
  const allowedOrigins = new Set(ctx.config.corsOrigins);
  const allowAnyOrigin = allowedOrigins.has("*");

  /**
   * Request headers a browser client is allowed to send.
   *
   * Beyond this gateway's own headers (`authorization`, `x-api-key`,
   * `x-conversation-id`, `x-opencode-agent`) this lists what the official SDKs
   * attach: the OpenAI SDKs send `openai-organization`/`openai-project` and
   * `x-stainless-*` runtime tags, and the Anthropic SDK refuses to run in a
   * browser unless the caller opts in with
   * `anthropic-dangerous-direct-browser-access`.
   */
  const ALLOWED_REQUEST_HEADERS = [
    "authorization",
    "content-type",
    "x-api-key",
    // `x-request-id` is read, echoed and documented as the correlation id, so a
    // browser must be allowed to send it.
    "x-request-id",
    "x-conversation-id",
    "x-opencode-agent",
    "anthropic-version",
    "anthropic-beta",
    "anthropic-dangerous-direct-browser-access",
    "openai-beta",
    "openai-organization",
    "openai-project",
    "x-stainless-arch",
    "x-stainless-lang",
    "x-stainless-os",
    "x-stainless-package-version",
    "x-stainless-runtime",
    "x-stainless-runtime-version",
    "x-stainless-retry-count",
    "x-stainless-timeout",
    "x-stainless-helper-method",
  ].join(", ");

  /**
   * Attach the CORS headers for an allowed origin.
   *
   * Shared with the `frameworkErrors` handler below: a malformed request target
   * is rejected by the router before any `onRequest` hook runs, so without this
   * the browser-facing headers of that rejection were missing entirely.
   */
  const applyCorsHeaders = (request: FastifyRequest, reply: FastifyReply): void => {
    const origin = request.headers.origin;
    if (typeof origin !== "string" || origin.length === 0) return;
    if (!allowAnyOrigin && !allowedOrigins.has(origin)) return;
    reply.header("access-control-allow-origin", allowAnyOrigin ? "*" : origin);
    reply.header("access-control-allow-headers", ALLOWED_REQUEST_HEADERS);
    reply.header("access-control-allow-methods", "GET, POST, DELETE, OPTIONS");
    reply.header("access-control-max-age", "86400");
    // `x-request-id` is set on every response; without this a browser cannot
    // read it, although the reference documents it as the correlation id.
    reply.header("access-control-expose-headers", "x-request-id, retry-after");
    // Append, never overwrite: another hook may already have set `vary`.
    reply.header("vary", appendVary(reply.getHeader("vary"), "origin"));
  };

  app.addHook("onRequest", async (request, reply) => {
    const origin = request.headers.origin;
    if (typeof origin !== "string" || origin.length === 0) return;
    applyCorsHeaders(request, reply);
  });

  // ------------------------------------------------------------- timeout ---
  // Body receipt is bounded before Fastify reads a single byte. This has to be an
  // `onRequest` hook ahead of every hook that can reject a request: Fastify runs
  // `preParsing` only when no earlier hook ended the request (`runPreParsing()`
  // returns as soon as `reply.sent` is true), and both authentication and the
  // rate limiter reject from `onRequest` below. Request-id and CORS hooks run
  // first so their headers survive this guard's rejection.
  app.addHook("onRequest", async (request, reply) => {
    armBodyDeadline(request, reply, ctx.config);
    // The public probes are exempt from authentication *and* from the rate
    // limiter, and none of them reads a body. Without this, an unauthenticated
    // caller could still make the gateway buffer and JSON-parse up to
    // `bodyLimitBytes` (64 MiB by default) per request — `POST /health` with a
    // 60 MiB body was received, parsed and answered `404`, while the same flood on
    // a private path was throttled at the authenticator.
    if (!isPublicPath(classifyPath(request))) return;
    const declaredLength = request.headers["content-length"];
    const declaresBody =
      request.headers["transfer-encoding"] !== undefined ||
      (typeof declaredLength === "string" && Number(declaredLength) > 0);
    if (declaresBody) {
      throw ApiError.badRequest("This endpoint does not accept a request body.", { code: "invalid_request" });
    }
  });

  // Preflight is answered after the body deadline is armed, so a slow or
  // declared-body OPTIONS connection is still bounded. A disallowed origin gets
  // 204 without CORS headers; the browser blocks it and sends no real request.
  app.addHook("onRequest", async (request, reply) => {
    if (request.method !== "OPTIONS") return;
    const origin = request.headers.origin;
    if (typeof origin !== "string" || origin.length === 0) return;
    return reply.status(204).send();
  });

  // ---------------------------------------------------------------- auth ---
  // The limiter pair is built first because the authenticator charges the
  // failed-authentication bucket on its rejection path. `recordRateLimitRejection`
  // is wired into the limiter set so the auth throttle — which is only reachable
  // from `requireApiKey()` and from the framework rejection path — is metered too.
  const recordRateLimitRejection = (scope: RateLimitScope): void => {
    ctx.metrics.rateLimitRejections.inc({ scope });
  };
  const limiters = createRateLimiters(ctx.config, undefined, recordRateLimitRejection);

  // `onRequest`, not `preHandler`: Fastify parses the body between `preParsing`
  // and `preHandler`, so a `preHandler` authenticator lets an anonymous caller
  // make the gateway buffer and JSON-parse up to `bodyLimitBytes`. Registered
  // after the CORS hooks above, so a preflight is still answered without a key.
  app.addHook("onRequest", requireApiKey(ctx.config, limiters));

  // --------------------------------------------------------- rate limit ---
  // Beside `requireApiKey`, and for the same reason an `onRequest` hook: the
  // limiter charges the caller before any body is read, and `/admin/*` has a
  // separate bucket.
  app.addHook("onRequest", requireRateLimit(ctx.config, limiters, recordRateLimitRejection));

  // Drain mode rejects new model work onRequest, before Fastify parses a body
  // or the adapter touches the upstream. Authenticated/rate-limited callers see
  // the surface-native 503; probes, models, token counting and admin stay up.
  app.addHook("onRequest", async (request) => {
    if (!ctx.drain.draining || request.method !== "POST") return;
    if (!MODEL_EXECUTING_PATHS.has(classifyPath(request))) return;
    throw new ApiError(503, "overloaded_error", "The gateway is draining and is not accepting new completions.", {
      code: "gateway_draining",
    });
  });

  // Buffered routes get a bounded socket timeout; streaming routes stay
  // unbounded so a long SSE answer is never cut off. This must stay a
  // `preHandler` because the bound depends on the parsed request body. Clearing
  // the body deadline here is what keeps it off a long `stream: true` response.
  app.addHook("preHandler", async (request, reply) => {
    clearBodyDeadline(request);
    applyRequestTimeout(request, reply, ctx.config);
  });

  app.addHook("preHandler", async (request, reply) => {
    if (await idempotency.handle(request, reply)) return reply;
  });

  // Per-key admission control runs after the parsed body is available and after
  // idempotency replay, so a replay of an already-executed turn is never charged
  // a second concurrency slot or blocked by a budget the original consumed.
  app.addHook("preHandler", async (request, reply) => {
    if (reply.sent) return;
    if (!MODEL_EXECUTING_PATHS.has(classifyPath(request))) return;
    const fingerprint = requestKeyFingerprint(request);
    const policy = ctx.config.keyPolicies?.[fingerprint];
    if (policy === undefined) return;

    try {
      const body = isRecord(request.body) ? request.body : undefined;
      const model = body !== undefined && typeof body["model"] === "string" ? body["model"] : undefined;
      if (
        policy.models !== undefined &&
        model !== undefined &&
        !keyPolicyAllowsModel(policy.models, model, ctx.config.modelAliases)
      ) {
        // Reuses the existing `model_disabled` status and envelope: the request
        // is valid, but this caller's policy does not permit the model.
        throw ApiError.badRequest("The configured API key policy does not allow this model.", {
          code: "key_model_denied",
          param: "model",
        });
      }

      const active = activeModelRequests.get(fingerprint) ?? 0;
      if (policy.maxConcurrent !== undefined && active >= policy.maxConcurrent) {
        throw new ApiError(
          429,
          "rate_limit_error",
          `Key concurrency limit exceeded: at most ${policy.maxConcurrent} model requests may run at once for this API key. ` +
            "Retry when an in-flight request completes.",
          { code: "key_concurrency_exceeded", retryAfterMs: 1_000 },
        );
      }

      const consumed = ctx.usage.snapshot().byKey[fingerprint];
      if (policy.tokenBudget !== undefined) {
        const usedTokens =
          consumed === undefined ? 0 : consumed.inputTokens + consumed.outputTokens + consumed.reasoningTokens;
        if (usedTokens >= policy.tokenBudget) {
          throw new ApiError(
            429,
            "rate_limit_error",
            `The API key has exhausted its configured token budget (${policy.tokenBudget} tokens). ` +
              "An operator must reset the usage ledger with DELETE /admin/usage.",
            { code: "key_budget_exceeded", retryAfterMs: 60_000 },
          );
        }
      }
      if (policy.costBudget !== undefined) {
        const usedCost = consumed?.cost ?? 0;
        if (usedCost >= policy.costBudget) {
          throw new ApiError(
            429,
            "rate_limit_error",
            `The API key has exhausted its configured cost budget (${policy.costBudget}). ` +
              "An operator must reset the usage ledger with DELETE /admin/usage.",
            { code: "key_budget_exceeded", retryAfterMs: 60_000 },
          );
        }
      }

      if (policy.maxConcurrent !== undefined) {
        activeModelRequests.set(fingerprint, active + 1);
        // `close` covers every exit from the response: a normal JSON finish, a
        // hijacked SSE stream ending, a route error and a client disconnect.
        reply.raw.once("close", () => {
          const current = activeModelRequests.get(fingerprint) ?? 0;
          if (current <= 1) activeModelRequests.delete(fingerprint);
          else activeModelRequests.set(fingerprint, current - 1);
        });
      }
    } catch (error) {
      // Admission rejections happen before the route executes, so the pending
      // idempotency capture must not cache or persist them as a completed turn.
      idempotency.abandon(request);
      throw error;
    }
  });

  // ------------------------------------------------------------- metrics ---
  // The normal exit. The `close` fallback attached in the first `onRequest` hook
  // covers the sockets that die before this one can run.
  app.addHook("onResponse", async (request, reply) => {
    // Never use the raw request URL as a label: prom-client keeps one series per
    // label set forever, so an anonymous caller hitting random paths could grow
    // the process heap without bound. Unmatched requests share one sentinel.
    const route = request.routeOptions?.url ?? "unmatched";
    recordRequestMetrics(reply, {
      method: request.method,
      route,
      status: String(reply.statusCode),
    });
  });

  // --------------------------------------------------------------- errors ---
  app.setErrorHandler((error, request, reply) => {
    const validation = (error as { validation?: Array<{ instancePath?: string }> }).validation;
    const message = error instanceof Error ? error.message : String(error);
    const frameworkStatus = (error as { statusCode?: number }).statusCode;
    const apiError =
      error instanceof ApiError
        ? error
        : validation && validation.length > 0
          ? ApiError.badRequest(message, { code: "invalid_request", param: validation[0]?.instancePath })
          : typeof frameworkStatus === "number" && frameworkStatus >= 400 && frameworkStatus < 500
            ? new ApiError(frameworkStatus, "invalid_request_error", "The request could not be processed.", {
                // The framework code is kept (a client can branch on
                // `FST_ERR_CTP_INVALID_JSON_BODY`), but the framework message is
                // not echoed: the JSON parser quotes request internals and the
                // `FST_ERR_*` text is not part of this gateway's error contract.
                code: (error as { code?: string }).code ?? "invalid_request",
              })
            : toApiError(error, "Internal server error while handling the request.");

    if (apiError.status >= 500) {
      request.log.error({ err: error, code: apiError.code }, "request failed");
    } else if (apiError.status === 401 || wasAuthRateLimited(request)) {
      // An authentication rejection is an audit event, not debug noise: it must
      // be visible at the default `info` level. The throttled form (a 429 from
      // the failed-auth limiter, which is charged on the rejection path) is the
      // same event once the caller has spent its budget, so it is audited too.
      // Neither the presented credential nor any header is logged — only the
      // request id and the route.
      request.log.warn(
        { requestId: request.id, method: request.method, route: request.routeOptions?.url ?? "unmatched" },
        apiError.status === 401
          ? "request rejected: authentication failed"
          : "request rejected: authentication throttled",
      );
    } else {
      request.log.debug({ code: apiError.code, message: apiError.message }, "request rejected");
    }

    if (apiError.retryAfterMs !== undefined && apiError.retryAfterMs > 0) {
      reply.header("retry-after", String(Math.ceil(apiError.retryAfterMs / 1000)));
    }

    if (isAnthropicSurface(request)) {
      return reply.status(apiError.status).send(toAnthropicError(apiError));
    }
    return reply.status(apiError.status).send(toOpenAiError(apiError));
  });

  app.setNotFoundHandler((request, reply) => {
    const error = ApiError.notFound(`No route for ${request.method} ${request.url.split("?")[0]}.`);
    if (isAnthropicSurface(request)) return reply.status(404).send(toAnthropicError(error));
    return reply.status(404).send(toOpenAiError(error));
  });

  // --------------------------------------------------------------- routes ---
  registerHealthRoutes(app, ctx);
  registerMetricsRoutes(app, ctx);
  registerAdminRoutes(app, ctx);

  registerOpenAiModelRoutes(app, ctx);
  registerOpenAiChatRoutes(app, ctx);
  registerOpenAiResponsesRoutes(app, ctx);
  registerOpenAiInputTokenRoutes(app, ctx);
  registerOpenAiCompletionRoutes(app, ctx);
  registerOpenAiEmbeddingRoutes(app, ctx);

  registerAnthropicMessageRoutes(app, ctx);
  registerAnthropicCountTokenRoutes(app, ctx);

  app.get("/", async () => ({
    service: SERVICE_NAME,
    version: VERSION,
    endpoints: [
      "POST /v1/chat/completions",
      "POST /v1/responses",
      "POST /v1/responses/input_tokens",
      "POST /v1/completions",
      "POST /v1/messages",
      "POST /v1/messages/count_tokens",
      "GET  /v1/models",
      "GET  /v1/models/{id}",
      "GET  /v1/models/*",
      "POST /v1/embeddings",
      "GET  /health",
      "GET  /ready",
      "GET  /healthz",
      "GET  /metrics",
      "GET  /admin/status",
      "GET  /admin/config",
      "GET  /admin/models",
      "GET  /admin/events",
      "POST /admin/models/refresh",
      "DELETE /admin/turns",
      "DELETE /admin/turns/by-request/{requestId}",
      "GET  /admin/sessions",
      "DELETE /admin/sessions",
      "DELETE /admin/sessions/{key}",
      "POST /admin/upstream/restart",
      "POST /admin/events/reconnect",
      "POST /admin/drain",
      "POST /admin/resume",
      "GET  /admin/usage",
      "DELETE /admin/usage",
      "GET  /admin/turns",
      "DELETE /admin/turns/{turnId}",
    ],
  }));

  return app;
}
