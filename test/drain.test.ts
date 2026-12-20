import { describe, expect, it } from "vitest";
import { buildServer } from "../src/server.js";
import { createTestContext, defaultScript } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };
const MODEL = "opencode/seaglass-alpha-free";

describe("explicit drain / maintenance mode (F-01)", () => {
  it("turns /ready unavailable, rejects new completions, keeps probes and admin up, and resumes", async () => {
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const ctx = createTestContext({
      script: async (request) => {
        await gate;
        return defaultScript(request);
      },
    });
    const app = await buildServer(ctx);
    try {
      // Warm the catalogue so /ready starts green.
      expect((await app.inject({ method: "GET", url: "/v1/models", headers: AUTH })).statusCode).toBe(200);
      expect((await app.inject({ method: "GET", url: "/ready" })).statusCode).toBe(200);

      expect((await app.inject({ method: "POST", url: "/admin/drain" })).statusCode).toBe(401);
      const drain = await app.inject({ method: "POST", url: "/admin/drain", headers: AUTH });
      expect(drain.statusCode).toBe(200);
      const state = drain.json() as { draining: boolean; since: string | null };
      expect(state.draining).toBe(true);
      expect(typeof state.since).toBe("string");
      const again = await app.inject({ method: "POST", url: "/admin/drain", headers: AUTH });
      expect(again.json()).toEqual(state);

      const ready = await app.inject({ method: "GET", url: "/ready" });
      expect(ready.statusCode).toBe(503);
      expect(ready.json().upstream.error).toBe("gateway is draining");
      expect((await app.inject({ method: "GET", url: "/health" })).statusCode).toBe(200);
      expect((await app.inject({ method: "GET", url: "/healthz" })).statusCode).toBe(200);

      const status = await app.inject({ method: "GET", url: "/admin/status", headers: AUTH });
      expect(status.json()).toMatchObject({ draining: true, drainingSince: state.since });

      const rejected = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: { model: MODEL, messages: [{ role: "user", content: "hi" }] },
      });
      expect(rejected.statusCode).toBe(503);
      expect(rejected.json().error.code).toBe("gateway_draining");

      const anthropicRejected = await app.inject({
        method: "POST",
        url: "/v1/messages",
        headers: AUTH,
        payload: { model: MODEL, max_tokens: 8, messages: [{ role: "user", content: "hi" }] },
      });
      expect(anthropicRejected.statusCode).toBe(503);
      expect(anthropicRejected.json().type).toBe("error");
      expect(anthropicRejected.json().error.message).toContain("draining");

      expect((await app.inject({ method: "GET", url: "/v1/models", headers: AUTH })).statusCode).toBe(200);
      expect(
        (
          await app.inject({
            method: "POST",
            url: "/v1/messages/count_tokens",
            headers: AUTH,
            payload: { model: MODEL, messages: [{ role: "user", content: "hi" }] },
          })
        ).statusCode,
      ).toBe(200);

      const resume = await app.inject({ method: "POST", url: "/admin/resume", headers: AUTH });
      expect(resume.json()).toEqual({ draining: false, since: null });
      expect((await app.inject({ method: "GET", url: "/ready" })).statusCode).toBe(200);
      release?.();
      const accepted = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: { model: MODEL, messages: [{ role: "user", content: "hi" }] },
      });
      expect(accepted.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });

  it("lets an in-flight buffered turn finish across drain", async () => {
    let started: (() => void) | undefined;
    const began = new Promise<void>((resolve) => { started = resolve; });
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const ctx = createTestContext({
      script: async (request) => {
        started?.();
        await gate;
        return defaultScript(request);
      },
    });
    const app = await buildServer(ctx);
    try {
      const inFlight = app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: { model: MODEL, messages: [{ role: "user", content: "slow" }] },
      });
      await began;
      const drain = await app.inject({ method: "POST", url: "/admin/drain", headers: AUTH });
      expect(drain.statusCode).toBe(200);
      release?.();
      const finished = await inFlight;
      expect(finished.statusCode).toBe(200);
      expect(finished.json().choices[0].message.content).toBe("Hello world");
    } finally {
      await app.close();
    }
  });
});
