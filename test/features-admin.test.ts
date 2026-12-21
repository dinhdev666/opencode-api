import { describe, expect, it } from "vitest";
import { buildServer } from "../src/server.js";
import { createTestContext } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };

describe("admin feature endpoints", () => {
  it("exposes read-only event diagnostics and model health behind admin auth", async () => {
    const ctx = createTestContext();
    ctx.models.recordModelFailure("opencode/big-pickle", { status: 429, retryAfterMs: 10_000 });
    const app = await buildServer(ctx);
    try {
      expect((await app.inject({ method: "GET", url: "/admin/events" })).statusCode).toBe(401);
      expect((await app.inject({ method: "GET", url: "/admin/models" })).statusCode).toBe(401);

      const events = await app.inject({ method: "GET", url: "/admin/events", headers: AUTH });
      expect(events.statusCode).toBe(200);
      expect(events.json()).toMatchObject({
        started: false,
        connected: false,
        generation: 0,
        droppedFrames: { malformed: 0, no_session: 0, no_subscriber: 0 },
      });

      const models = await app.inject({ method: "GET", url: "/admin/models", headers: AUTH });
      expect(models.statusCode).toBe(200);
      const body = models.json() as {
        health: { entries: Array<{ model: string; state: string; healthy: boolean }> };
        cached: unknown;
      };
      expect(body.health.entries).toEqual([
        expect.objectContaining({ model: "opencode/big-pickle", state: "open", healthy: false }),
      ]);
      expect(body.cached).toBeNull();
    } finally {
      await app.close();
    }
  });

  it("filters turns by request id and cancels by request id or all turns", async () => {
    const ctx = createTestContext();
    const first = ctx.turns.register({ requestId: "req-one", surface: "openai.chat", model: "m", stream: false });
    const second = ctx.turns.register({ requestId: "req-two", surface: "openai.chat", model: "m", stream: true });
    const third = ctx.turns.register({ requestId: "req-two", surface: "anthropic.messages", model: "m", stream: true });
    const app = await buildServer(ctx);
    try {
      const filtered = await app.inject({ method: "GET", url: "/admin/turns?requestId=req-two", headers: AUTH });
      expect(filtered.statusCode).toBe(200);
      expect(filtered.json()).toMatchObject({
        turns: [
          { turnId: second.turnId, requestId: "req-two", cancelledByOperator: false },
          { turnId: third.turnId, requestId: "req-two", cancelledByOperator: false },
        ],
      });
      expect(second.signal.aborted).toBe(false);

      const byRequest = await app.inject({
        method: "DELETE",
        url: "/admin/turns/by-request/req-two",
        headers: AUTH,
      });
      expect(byRequest.statusCode).toBe(200);
      expect(byRequest.json()).toEqual({ requestId: "req-two", cancelled: 2 });
      expect(second.signal.aborted).toBe(true);
      expect(third.signal.aborted).toBe(true);
      expect(first.signal.aborted).toBe(false);

      const all = await app.inject({ method: "DELETE", url: "/admin/turns", headers: AUTH });
      expect(all.statusCode).toBe(200);
      expect(all.json()).toEqual({ cancelled: 3 });
      expect(first.signal.aborted).toBe(true);
    } finally {
      await app.close();
    }
  });

  it("rejects repeated requestId query values", async () => {
    const app = await buildServer(createTestContext());
    try {
      const response = await app.inject({
        method: "GET",
        url: "/admin/turns?requestId=a&requestId=b",
        headers: AUTH,
      });
      expect(response.statusCode).toBe(400);
      expect(response.json()).toMatchObject({ error: { code: "invalid_request", param: "requestId" } });
    } finally {
      await app.close();
    }
  });
});
