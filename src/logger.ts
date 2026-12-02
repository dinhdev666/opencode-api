import pino, { type Logger, type LoggerOptions } from "pino";
import type { Config } from "./config.js";

export type { Logger };

/**
 * Build the process logger.
 *
 * Pretty transport is loaded lazily and only when requested, so production
 * deployments never need the extra dependency chain at runtime.
 */
export function createLogger(config: Config): Logger {
  const options: LoggerOptions = {
    level: config.logLevel,
    base: { service: "opencode-api", instance: config.instanceId },
    timestamp: pino.stdTimeFunctions.isoTime,
    redact: {
      paths: [
        "req.headers.authorization",
        "req.headers['x-api-key']",
        "headers.authorization",
        "headers['x-api-key']",
        "password",
        "apiKey",
        "*.password",
        "*.apiKey",
      ],
      censor: "[redacted]",
    },
  };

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

/** Logger used before configuration is available (module import time). */
export const bootstrapLogger: Logger = pino({
  level: process.env["OPENCODE_LOG_LEVEL"] ?? "info",
  base: { service: "opencode-api" },
});
