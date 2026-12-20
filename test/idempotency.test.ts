import type { AddressInfo } from "node:net";
import { EventEmitter } from "node:events";
import { describe, expect, it } from "vitest";
import { buildServer } from "../src/server.js";
import { IdempotencyStore } from "../src/http/idempotency.js";
import { createTestContext, defaultScript } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/seaglass-alpha-free";
const CHAT = { model: MODEL, messages: [{ role: "user", content: "hello" }] };

describe("Idempotency-Key replay (F-05)", () => {
  it("does not grow pending entries past the configured entry cap", async () => {
    class FakeRaw extends EventEmitter {
      statusCode = 200;
      writableFinished = false;
      writeHead(): this { return this; }
      getHeaders(): Record<string, string> { return { "content-type": "application/json" }; }
      write(): boolean { return true; }
      end(): this { this.writableFinished = true; this.emit("close"); return this; }
    }
    const store = new IdempotencyStore({ maxEntries: 1 });
    const makeReply = () => ({ raw: new FakeRaw() });
    const makeRequest = (key: string) =>
      ({
        method: "POST",
        routeOptions: { url: "/v1/chat/completions" },
        headers: { "idempotency-key": key },
        body: { model: "m", messages: [] },
      }) as never;
    expect(await store.handle(makeRequest("one"), makeReply() as never)).toBe(false);
    expect(store.size()).toBe(1);
    expect(await store.handle(makeRequest("two"), makeReply() as never)).toBe(false);
    expect(store.size()).toBe(1);
  });

  it("replays a completed buffered response with stable ids and the current request id", async () => {
    let runs = 0;
    const ctx = createTestContext({
      script: (request) => {
        runs += 1;
        return defaultScript(request);
      },
    });
    const app = await buildServer(ctx);
    try {
      const first = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "key-1", "x-request-id": "req-first" },
        payload: CHAT,
      });
      expect(first.statusCode).toBe(200);
      expect(first.headers["x-request-id"]).toBe("req-first");
      expect(first.headers["idempotency-replayed"]).toBeUndefined();
      expect(runs).toBe(1);

      const second = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "key-1", "x-request-id": "req-second" },
        payload: CHAT,
      });
      expect(second.statusCode).toBe(200);
      expect(second.headers["idempotency-replayed"]).toBe("true");
      expect(second.headers["x-request-id"]).toBe("req-second");
      expect(second.body).toBe(first.body);
      expect(runs).toBe(1);

      const conflict = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "key-1" },
        payload: { ...CHAT, messages: [{ role: "user", content: "different" }] },
      });
      expect(conflict.statusCode).toBe(409);
      expect(conflict.json().error.code).toBe("idempotency_key_reused");
      expect(runs).toBe(1);
    } finally {
      await app.close();
    }
  });

  it("validates the key and isolates callers by credential fingerprint", async () => {
    let runs = 0;
    const ctx = createTestContext({
      config: { apiKeys: ["test-key", "other-key"] },
      script: (request) => {
        runs += 1;
        return defaultScript(request);
      },
    });
    const app = await buildServer(ctx);
    try {
      const invalid = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "bad key!" },
        payload: CHAT,
      });
      expect(invalid.statusCode).toBe(400);
      expect(invalid.json().error).toMatchObject({ code: "invalid_request", param: "Idempotency-Key" });
      expect(runs).toBe(0);

      const first = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "shared-key" },
        payload: CHAT,
      });
      expect(first.statusCode).toBe(200);
      const otherCaller = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { authorization: "Bearer other-key", "idempotency-key": "shared-key" },
        payload: CHAT,
      });
      expect(otherCaller.statusCode).toBe(200);
      expect(otherCaller.headers["idempotency-replayed"]).toBeUndefined();
      expect(runs).toBe(2);
      expect(otherCaller.body).not.toBe(first.body);
    } finally {
      await app.close();
    }
  });

  it("captures and replays an SSE transcript, including streaming responses", async () => {
    let runs = 0;
    const ctx = createTestContext({
      script: (request) => {
        runs += 1;
        return defaultScript(request);
      },
    });
    const app = await buildServer(ctx);
    try {
      const payload = { ...CHAT, stream: true };
      const first = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "stream-1" },
        payload,
      });
      expect(first.statusCode).toBe(200);
      expect(first.headers["content-type"]).toContain("text/event-stream");
      expect(first.body).toContain("[DONE]");
      const second = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "stream-1" },
        payload,
      });
      expect(second.statusCode).toBe(200);
      expect(second.headers["content-type"]).toContain("text/event-stream");
      expect(second.headers["idempotency-replayed"]).toBe("true");
      expect(second.body).toBe(first.body);
      expect(runs).toBe(1);
    } finally {
      await app.close();
    }
  });

  it("deduplicates concurrent identical requests to one execution", async () => {
    let runs = 0;
    let started: (() => void) | undefined;
    const began = new Promise<void>((resolve) => { started = resolve; });
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const ctx = createTestContext({
      script: async (request) => {
        runs += 1;
        if (runs === 1) {
          started?.();
          await gate;
        }
        return defaultScript(request);
      },
    });
    const app = await buildServer(ctx);
    try {
      const first = app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "concurrent-1" },
        payload: CHAT,
      });
      await began;
      const second = app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { ...AUTH, "idempotency-key": "concurrent-1" },
        payload: CHAT,
      });
      await new Promise((resolve) => setTimeout(resolve, 25));
      expect(runs).toBe(1);
      release?.();
      const [firstResponse, secondResponse] = await Promise.all([first, second]);
      expect(firstResponse.statusCode).toBe(200);
      expect(secondResponse.statusCode).toBe(200);
      expect(secondResponse.headers["idempotency-replayed"]).toBe("true");
      expect(secondResponse.body).toBe(firstResponse.body);
      expect(runs).toBe(1);
    } finally {
      release?.();
      await app.close();
    }
  });

  it("caches terminal errors and replays them without re-running the route logic", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      const payload = { model: MODEL, messages: [{ role: "user", content: "hi" }] };
      const first = await app.inject({
        method: "POST",
        url: "/v1/messages",
        headers: { ...AUTH, "idempotency-key": "error-1" },
        payload,
      });
      expect(first.statusCode).toBe(400);
      const second = await app.inject({
        method: "POST",
        url: "/v1/messages",
        headers: { ...AUTH, "idempotency-key": "error-1" },
        payload,
      });
      expect(second.statusCode).toBe(400);
      expect(second.headers["idempotency-replayed"]).toBe("true");
      expect(second.body).toBe(first.body);
    } finally {
      await app.close();
    }
  });

  it("releases the key when the original client disconnects before completion", async () => {
    let runs = 0;
    let started: (() => void) | undefined;
    const began = new Promise<void>((resolve) => { started = resolve; });
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const ctx = createTestContext({
      script: async (request) => {
        runs += 1;
        if (runs === 1) {
          started?.();
          await gate;
        }
        return defaultScript(request);
      },
    });
    const app = await buildServer(ctx);
    let baseUrl = "";
    try {
      await app.listen({ host: "127.0.0.1", port: 0 });
      baseUrl = `http://127.0.0.1:${(app.server.address() as AddressInfo).port}`;
      const controller = new AbortController();
      const first = fetch(`${baseUrl}/v1/chat/completions`, {
        method: "POST",
        headers: { ...AUTH, "content-type": "application/json", "idempotency-key": "abandon-1" },
        body: JSON.stringify(CHAT),
        signal: controller.signal,
      });
      await began;
      controller.abort();
      await expect(first).rejects.toThrow();
      await new Promise((resolve) => setTimeout(resolve, 50));
      release?.();
      await new Promise((resolve) => setTimeout(resolve, 25));

      const retry = await fetch(`${baseUrl}/v1/chat/completions`, {
        method: "POST",
        headers: { ...AUTH, "content-type": "application/json", "idempotency-key": "abandon-1" },
        body: JSON.stringify(CHAT),
      });
      expect(retry.status).toBe(200);
      expect(retry.headers.get("idempotency-replayed")).toBeNull();
      expect(runs).toBe(2);
    } finally {
      release?.();
      await app.close();
    }
  });
});
