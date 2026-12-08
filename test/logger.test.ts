/**
 * Unit tests for the pino options shared by every destination (P-06).
 *
 * The request line is written by Fastify through the `loggerInstance`, so the
 * regression is only observable end-to-end: build the real server over a pino
 * logger whose destination is an in-memory stream, inject a request whose query
 * string carries a secret and assert on what that stream captured.
 */
import { Writable } from "node:stream";
import pino from "pino";
import { describe, expect, it } from "vitest";
import { loggerOptions } from "../src/logger.js";
import { buildServer } from "../src/server.js";
import { createTestContext } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };

/** A pino destination that keeps every written line in memory. */
function memoryStream(lines: string[]): Writable {
  return new Writable({
    write(chunk: Buffer | string, _encoding, callback) {
      lines.push(typeof chunk === "string" ? chunk : chunk.toString("utf8"));
      callback();
    },
  });
}

interface CapturedRequestLine {
  msg?: string;
  req?: { method?: string; url?: string; host?: string; remoteAddress?: string };
}

describe("loggerOptions request serialization (P-06)", () => {
  it("does not log the query string of a request", async () => {
    const ctx = createTestContext();
    // `createTestContext` builds a silent logger; the level is raised here so
    // Fastify emits its `incoming request` line, which is the line that used to
    // carry the raw URL.
    const lines: string[] = [];
    const log = pino({ ...loggerOptions(ctx.config), level: "info" }, memoryStream(lines));
    const app = await buildServer({ ...ctx, log });

    try {
      const response = await app.inject({
        method: "GET",
        url: "/v1/models?api_key=SUPER-SECRET",
        headers: AUTH,
      });
      expect(response.statusCode).toBe(200);
    } finally {
      await app.close();
    }

    const captured = lines.join("");
    // The line has to exist at all, otherwise the two assertions below would
    // pass on an empty capture.
    expect(captured).toContain("incoming request");
    expect(captured).toContain("/v1/models");
    expect(captured).not.toContain("SUPER-SECRET");

    const records = lines
      .flatMap((line) => line.split("\n"))
      .map((line) => line.trim())
      .filter((line) => line !== "")
      .map((line) => JSON.parse(line) as CapturedRequestLine);
    const requestLine = records.find((record) => record.msg === "incoming request");
    expect(requestLine?.req?.method).toBe("GET");
    // The path survives without its query string, and the fields the default
    // Fastify serializer reports are still there.
    expect(requestLine?.req?.url).toBe("/v1/models");
    expect(requestLine?.req?.host).toBeTruthy();
    expect(requestLine?.req?.remoteAddress).toBeTruthy();
  });
});
