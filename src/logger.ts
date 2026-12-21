import pino, { type Logger, type LoggerOptions } from "pino";
import type { Config } from "./config.js";

export type { Logger };

/**
 * Paths whose values must never reach a log line.
 *
 * The list covers the secret vocabulary of the whole codebase: caller
 * credentials (`authorization`, `x-api-key`), the upstream server password
 * (`upstreamPassword`, `OPENCODE_SERVER_PASSWORD`) and generic `password` /
 * `apiKey` fields. `*` matches exactly one level, so each credential spelling is
 * listed at every depth the logger is known to see: `authorization` at the top
 * level, `*.authorization` inside a one-level object, and `*.*.authorization`
 * and `*.*.*.authorization` for the `{ context: { headers: {...} } }` /
 * `{ context: { req: { headers: {...} } } }` shapes a callback-style log argument
 * produces. Depth is bounded on purpose — a path list is not a substitute for
 * never logging a secret, and pino has no wildcard-recursive form.
 */
const REDACT_PATHS: readonly string[] = [
  "req.headers.authorization",
  "req.headers['x-api-key']",
  "headers.authorization",
  "headers['x-api-key']",
  // An `ApiError` retains the raw upstream body and request detail map for
  // programmatic use. They are never meant for a log line: the error serializer
  // below strips them from `err`, and these paths cover a caller that logs either
  // field under any other key.
  "upstreamBody",
  "details",
  "password",
  "apiKey",
  "authorization",
  "upstreamPassword",
  "*.password",
  "*.apiKey",
  "*.authorization",
  "*.upstreamPassword",
  "*.*.authorization",
  "*.*['x-api-key']",
  "*.*.password",
  "*.*.apiKey",
  "*.*.upstreamPassword",
  "*.*.*.authorization",
  "*.*.*['x-api-key']",
  "*.*.*.password",
  "*.*.*.apiKey",
  "*.*.*.upstreamPassword",
  "*.upstreamBody",
  "*.details",
  "*.*.upstreamBody",
  "*.*.details",
  "*.*.*.upstreamBody",
  "*.*.*.details",
];

/** Build the pino options shared by every destination. */
export function loggerOptions(config: Config): LoggerOptions {
  return {
    level: config.logLevel,
    base: { service: "opencode-api", instance: config.instanceId },
    timestamp: pino.stdTimeFunctions.isoTime,
    serializers: { req: requestSerializer, err: errorSerializer },
    redact: {
      paths: [...REDACT_PATHS],
      censor: "[redacted]",
      remove: false,
    },
  };
}

/**
 * Allow-list the error fields that are safe to log.
 *
 * `ApiError` keeps `upstreamBody` (up to 500 characters of the provider's raw
 * response) and `details` as enumerable properties for programmatic callers.
 * Pino's default `err` serializer copies every enumerable property, so logging
 * one leaked an upstream `Authorization` header or a prompt fragment verbatim.
 * Only the diagnostic vocabulary is kept: type, message, code, status, kind and
 * stack. Anything else — including `cause`, `details` and `upstreamBody` — never
 * reaches the destination.
 */
function errorSerializer(value: unknown): Record<string, unknown> {
  if (value instanceof Error) {
    const error = value as Error & {
      code?: unknown;
      status?: unknown;
      statusCode?: unknown;
      kind?: unknown;
    };
    const status = typeof error.status === "number" ? error.status : error.statusCode;
    return {
      type: error.name,
      message: error.message,
      ...(typeof error.code === "string" || typeof error.code === "number" ? { code: error.code } : {}),
      ...(typeof status === "number" ? { status } : {}),
      ...(typeof error.kind === "string" ? { kind: error.kind } : {}),
      ...(typeof error.stack === "string" ? { stack: error.stack } : {}),
    };
  }
  if (typeof value === "object" && value !== null) {
    const record = value as Record<string, unknown>;
    const allowed: Record<string, unknown> = {};
    for (const key of ["type", "message", "code", "status", "kind", "stack"] as const) {
      if (record[key] !== undefined) allowed[key] = record[key];
    }
    return allowed;
  }
  return { message: String(value) };
}

/**
 * The request shape a pino `req` serializer receives.
 *
 * Fastify passes its `FastifyRequest` through, but every field is typed
 * `unknown` here: the serializer is the last boundary before the log line, so a
 * missing or differently shaped property must degrade instead of throwing
 * inside the logger.
 */
interface LoggedRequest {
  method?: unknown;
  url?: unknown;
  host?: unknown;
  ip?: unknown;
  headers?: Record<string, unknown>;
  socket?: { remotePort?: unknown } | null;
}

/**
 * Serialize a request line without its query string.
 *
 * Fastify's default serializer (`node_modules/fastify/lib/logger-pino.js`)
 * passes `req.url` through verbatim, so a credential sent as a query parameter
 * (`?api_key=…`, a presigned token) reaches the operator's log even though the
 * gateway never reads it. Fastify merges a `loggerInstance`'s serializers over
 * its own, so replacing `req` here is the supported extension point; the other
 * fields keep the default serializer's shape.
 */
function requestSerializer(request: LoggedRequest): Record<string, unknown> {
  const url = typeof request.url === "string" ? request.url : "";
  // Only the first `?` starts the query string; everything before it is the
  // path, so a query value can never influence the logged value.
  const queryStart = url.indexOf("?");
  const path = queryStart === -1 ? url : url.slice(0, queryStart);
  const headers = request.headers;
  return {
    method: request.method,
    url: path,
    version: headers === undefined ? undefined : headers["accept-version"],
    host: request.host,
    remoteAddress: request.ip,
    remotePort: request.socket?.remotePort,
  };
}

/**
 * Build the process logger.
 *
 * Pretty transport is loaded lazily and only when requested, so production
 * deployments never need the extra dependency chain at runtime.
 */
export function createLogger(config: Config): Logger {
  const options = loggerOptions(config);

  if (config.logPretty) {
    try {
      return pino({
        ...options,
        transport: {
          target: "pino-pretty",
          options: { colorize: true, translateTime: "SYS:HH:MM:ss.l", ignore: "pid,hostname,service,instance" },
        },
      });
    } catch {
      // pino-pretty is optional; fall through to plain JSON output.
    }
  }
  return pino(options);
}
