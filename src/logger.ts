import pino, { type Logger, type LoggerOptions } from "pino";
import type { Config } from "./config.js";

export type { Logger };

/**
 * Paths whose values must never reach a log line.
 *
 * The list covers the secret vocabulary of the whole codebase: caller
 * credentials (`authorization`, `x-api-key`), the upstream server password
 * (`upstreamPassword`, `OPENCODE_SERVER_PASSWORD`) and generic `password` /
 * `apiKey` fields. `*` matches one level, so `*.*.authorization` covers an
 * `{ context: { headers: { authorization } } }` callback-style log argument.
 */
export const REDACT_PATHS: readonly string[] = [
  "req.headers.authorization",
  "req.headers['x-api-key']",
  "headers.authorization",
  "headers['x-api-key']",
  "password",
  "apiKey",
  "*.password",
  "*.apiKey",
  "*.authorization",
  "*.upstreamPassword",
  "upstreamPassword",
  "*.*.authorization",
  "*.*['x-api-key']",
  "*.*.password",
  "*.*.apiKey",
  "*.*.upstreamPassword",
];

/** Build the pino options shared by every destination. */
export function loggerOptions(config: Config): LoggerOptions {
  return {
    level: config.logLevel,
    base: { service: "opencode-api", instance: config.instanceId },
    timestamp: pino.stdTimeFunctions.isoTime,
    redact: {
      paths: [...REDACT_PATHS],
      censor: "[redacted]",
      remove: false,
    },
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