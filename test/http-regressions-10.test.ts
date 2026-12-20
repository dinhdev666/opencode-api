import { execFile, spawnSync } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import pino from "pino";
import { describe, expect, it } from "vitest";
import { buildServer } from "../src/server.js";
import { createTestContext } from "./helpers/context.js";

const execFileAsync = promisify(execFile);
const AUTH = { authorization: "Bearer test-key" };
const REPO_ROOT = path.resolve(import.meta.dirname, "..");

describe("round 10 HTTP and tooling regressions", () => {
  it("B-17 requires authentication for non-GET /metrics requests before parsing bodies", async () => {
    const ctx = createTestContext({
      config: { metricsPublic: true, metricsToken: undefined, metricsEnabled: true, bodyLimitBytes: 1_024 },
    });
    const app = await buildServer(ctx);
    try {
      const small = await app.inject({
        method: "POST",
        url: "/metrics",
        headers: { "content-type": "application/json" },
        payload: { ok: true },
      });
      expect(small.statusCode).toBe(401);
      const oversized = await app.inject({
        method: "POST",
        url: "/metrics",
        headers: { "content-type": "application/json" },
        payload: { data: "x".repeat(4_096) },
      });
      expect(oversized.statusCode).toBe(401);
    } finally {
      await app.close();
    }
  });

  it("B-18 keeps request-id and CORS headers on the public-body rejection", async () => {
    const ctx = createTestContext({ config: { corsOrigins: ["https://allowed.example"] } });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({
        method: "POST",
        url: "/health",
        headers: {
          origin: "https://allowed.example",
          "x-request-id": "abc-123",
          "content-type": "application/json",
        },
        payload: { unexpected: true },
      });
      expect(response.statusCode).toBe(400);
      expect(response.headers["x-request-id"]).toBe("abc-123");
      expect(response.headers["access-control-allow-origin"]).toBe("https://allowed.example");
      expect(String(response.headers["vary"])).toContain("origin");
      expect(String(response.headers["access-control-expose-headers"])).toContain("retry-after");
      const optionsWithBody = await app.inject({
        method: "OPTIONS",
        url: "/health",
        headers: {
          origin: "https://allowed.example",
          "x-request-id": "options-body",
          "content-type": "application/json",
        },
        payload: { unexpected: true },
      });
      expect(optionsWithBody.statusCode).toBe(400);
      expect(optionsWithBody.headers["x-request-id"]).toBe("options-body");
      expect(optionsWithBody.headers["access-control-allow-origin"]).toBe("https://allowed.example");
    } finally {
      await app.close();
    }
  });

  it("B-18 audits throttled malformed request targets at warn level", async () => {
    const ctx = createTestContext({ config: { logLevel: "warn", logPretty: false } });
    const lines: string[] = [];
    (ctx as unknown as { log: unknown }).log = pino(
      { level: "warn" },
      { write(line: string) { lines.push(line); } } as never,
    );
    const app = await buildServer(ctx);
    try {
      let throttled = false;
      for (let attempt = 0; attempt < 12; attempt += 1) {
        const response = await app.inject({ method: "GET", url: "/%FF" });
        if (response.statusCode === 429) throttled = true;
      }
      expect(throttled).toBe(true);
      expect(lines.join("")).toContain("authentication throttled");
    } finally {
      await app.close();
    }
  });

  it("B-19 charges a keyed public /metrics scrape to the API bucket", async () => {
    const ctx = createTestContext({
      config: {
        metricsPublic: true,
        metricsToken: undefined,
        metricsEnabled: true,
        rateLimitRpm: 600,
        rateLimitBurst: 600,
      },
    });
    const app = await buildServer(ctx);
    try {
      for (let scrape = 0; scrape < 11; scrape += 1) {
        const response = await app.inject({ method: "GET", url: "/metrics", headers: AUTH });
        expect(response.statusCode, `scrape ${scrape + 1}`).toBe(200);
      }
    } finally {
      await app.close();
    }
  });

  it("I-03 allows current SDK headers in browser preflights and exposes retry-after", async () => {
    const ctx = createTestContext({
      config: { corsOrigins: ["https://allowed.example"], rateLimitRpm: 1, rateLimitBurst: 1 },
    });
    const app = await buildServer(ctx);
    try {
      const preflight = await app.inject({
        method: "OPTIONS",
        url: "/v1/messages",
        headers: {
          origin: "https://allowed.example",
          "access-control-request-method": "POST",
          "access-control-request-headers":
            "x-stainless-retry-count, x-stainless-timeout, x-stainless-helper-method",
        },
      });
      expect(preflight.statusCode).toBe(204);
      const allowed = String(preflight.headers["access-control-allow-headers"]);
      expect(allowed).toContain("x-stainless-retry-count");
      expect(allowed).toContain("x-stainless-timeout");
      expect(allowed).toContain("x-stainless-helper-method");

      const first = await app.inject({
        method: "GET",
        url: "/v1/models",
        headers: { ...AUTH, origin: "https://allowed.example" },
      });
      expect(first.statusCode).toBe(200);
      const second = await app.inject({
        method: "GET",
        url: "/v1/models",
        headers: { ...AUTH, origin: "https://allowed.example" },
      });
      expect(second.statusCode).toBe(429);
      expect(second.headers["retry-after"]).toBeDefined();
      expect(String(second.headers["access-control-expose-headers"])).toContain("retry-after");
    } finally {
      await app.close();
    }
  });

  it("I-06 honours a non-default OPENCODE_METRICS_RATE_LIMIT_RPM budget", async () => {
    const ctx = createTestContext({
      config: {
        metricsEnabled: true,
        metricsPublic: true,
        rateLimitRpm: 0,
        metricsRateLimitRpm: 120,
      },
    });
    const app = await buildServer(ctx);
    try {
      for (let scrape = 0; scrape < 20; scrape += 1) {
        const response = await app.inject({
          method: "GET",
          url: "/metrics",
          remoteAddress: "198.51.100.40",
        });
        expect(response.statusCode, `scrape ${scrape + 1}`).toBe(200);
      }
      const throttled = await app.inject({
        method: "GET",
        url: "/metrics",
        remoteAddress: "198.51.100.40",
      });
      expect(throttled.statusCode).toBe(429);
    } finally {
      await app.close();
    }
  });

  it("B-21 rejects unknown setup flags and refuses to downgrade a custom key with --force alone", () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-setup-"));
    fs.mkdirSync(path.join(root, "scripts"));
    fs.copyFileSync(path.join(REPO_ROOT, "scripts", "init-env.mjs"), path.join(root, "scripts", "init-env.mjs"));
    fs.copyFileSync(path.join(REPO_ROOT, ".env.example"), path.join(root, ".env.example"));
    const script = path.join(root, "scripts", "init-env.mjs");
    try {
      const typo = spawnSync(process.execPath, [script, "--randon"], { encoding: "utf8" });
      expect(typo.status).toBe(2);
      expect(typo.stderr).toContain("Unknown option");
      expect(fs.existsSync(path.join(root, ".env"))).toBe(false);

      fs.writeFileSync(path.join(root, ".env"), "OPENCODE_API_KEYS=custom-secret-value\n");
      const forced = spawnSync(process.execPath, [script, "--force"], { encoding: "utf8" });
      expect(forced.status).toBe(2);
      expect(forced.stderr).toContain("refusing to downgrade");
      expect(fs.readFileSync(path.join(root, ".env"), "utf8")).toContain("custom-secret-value");

      const rotated = spawnSync(process.execPath, [script, "--random", "--force"], { encoding: "utf8" });
      expect(rotated.status).toBe(0);
      const content = fs.readFileSync(path.join(root, ".env"), "utf8");
      expect(content).not.toContain("custom-secret-value");
      expect(content).not.toContain("sk-dummy-123");
    } finally {
      fs.rmSync(root, { recursive: true, force: true });
    }
  });

  it("B-22 runs the smoke script with a multi-key OPENCODE_API_KEYS value", async () => {
    const server = http.createServer((request, response) => {
      const valid = request.headers.authorization === "Bearer key-one" || request.headers["x-api-key"] === "key-one";
      if (request.url === "/health") {
        response.writeHead(200, { "content-type": "application/json" });
        response.end(JSON.stringify({ status: "ok", service: "opencode-api", version: "1.0.0", upstream: { ready: true } }));
        return;
      }
      if (!valid) {
        response.writeHead(401, { "content-type": "application/json" });
        response.end(JSON.stringify({ error: { message: "unauthorized", type: "invalid_request_error", code: "authentication_error" } }));
        return;
      }
      if (request.url === "/v1/models") {
        response.writeHead(200, { "content-type": "application/json" });
        response.end(JSON.stringify({
          object: "list",
          data: [{ id: "opencode/test", reasoning: { supported: true, efforts: ["low", "high"] } }],
        }));
        return;
      }
      if (request.url === "/v1/chat/completions") {
        let raw = "";
        request.on("data", (chunk: Buffer) => { raw += chunk.toString("utf8"); });
        request.on("end", () => {
          const body = JSON.parse(raw) as { stream?: boolean };
          if (body.stream === true) {
            response.writeHead(200, { "content-type": "text/event-stream" });
            response.write(`data: ${JSON.stringify({ id: "c1", object: "chat.completion.chunk", created: 1, model: "opencode/test", choices: [{ index: 0, delta: { content: "pong" }, finish_reason: null }] })}\n\n`);
            response.write(`data: ${JSON.stringify({ id: "c1", object: "chat.completion.chunk", created: 1, model: "opencode/test", choices: [{ index: 0, delta: {}, finish_reason: "stop" }] })}\n\n`);
            response.end("data: [DONE]\n\n");
            return;
          }
          response.writeHead(200, { "content-type": "application/json" });
          response.end(JSON.stringify({
            id: "c1",
            object: "chat.completion",
            created: 1,
            model: "opencode/test",
            choices: [{ index: 0, message: { role: "assistant", content: "pong" }, finish_reason: "stop" }],
            usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2 },
          }));
        });
        return;
      }
      if (request.url === "/v1/messages") {
        request.resume();
        request.on("end", () => {
          response.writeHead(200, { "content-type": "application/json" });
          response.end(JSON.stringify({
            id: "msg_1",
            type: "message",
            role: "assistant",
            model: "opencode/test",
            content: [{ type: "text", text: "pong" }],
            stop_reason: "end_turn",
            stop_sequence: null,
            usage: { input_tokens: 1, output_tokens: 1 },
          }));
        });
        return;
      }
      response.writeHead(404, { "content-type": "application/json" });
      response.end("{}");
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address() as AddressInfo;
    try {
      const env: NodeJS.ProcessEnv = {
        ...process.env,
        OPENCODE_API_URL: `http://127.0.0.1:${address.port}`,
        OPENCODE_API_KEYS: "key-one,key-two",
        SMOKE_REQUEST_TIMEOUT_MS: "5000",
        SMOKE_STREAM_TIMEOUT_MS: "5000",
        SMOKE_HEALTH_TIMEOUT_MS: "5000",
      };
      delete env.OPENCODE_API_KEY;
      const child = execFileAsync(process.execPath, [path.join(REPO_ROOT, "scripts", "smoke.mjs"), "--model", "opencode/test"], {
        env,
        timeout: 15_000,
      });
      const result = await child;
      expect(result.stderr).not.toContain("401");
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});
