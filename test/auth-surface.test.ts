/**
 * Route classification regression tests (proposal P1).
 *
 * `request.url` keeps the bytes the caller sent while Fastify's router matches
 * on the percent-decoded path, so classifying on the raw URL let a general API
 * key reach every `/admin/*` route through an encoded spelling such as
 * `/%61dmin/config`. These tests drive the real app through `app.inject()` and
 * pin the classification that the dispatcher actually uses.
 */
import { describe, expect, it } from "vitest";
import { classifyPath } from "../src/auth.js";
import { buildServer } from "../src/server.js";
import { createTestContext } from "./helpers/context.js";

const GENERAL = "general-key";
const ADMIN = "admin-key";

function build() {
  return createTestContext({
    config: { apiKeys: [GENERAL], adminApiKeys: [ADMIN], usingDefaultApiKey: false, metricsEnabled: false },
  });
}

describe("route classification", () => {
  it("classifies on the matched route rather than the raw encoded URL", () => {
    const matched = { routeOptions: { url: "/admin/config" }, url: "/%61dmin/config" };
    expect(classifyPath(matched as never)).toBe("/admin/config");

    // An unmatched path has no route pattern and falls back to the canonical
    // raw URL, so an unknown encoded path is still not treated as an admin route.
    const unmatched = { routeOptions: {}, url: "/%61dmin/nothing" };
    expect(classifyPath(unmatched as never)).toBe("/%61dmin/nothing");
  });

  it("rejects a general key on the plain admin route", async () => {
    const app = await buildServer(build());
    try {
      const response = await app.inject({
        method: "GET",
        url: "/admin/config",
        headers: { authorization: `Bearer ${GENERAL}` },
      });
      expect(response.statusCode).toBe(401);
    } finally {
      await app.close();
    }
  });

  it("accepts an admin key on the plain admin route", async () => {
    const app = await buildServer(build());
    try {
      const response = await app.inject({
        method: "GET",
        url: "/admin/config",
        headers: { authorization: `Bearer ${ADMIN}` },
      });
      expect(response.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });

  it("rejects a general key on a percent-encoded admin route", async () => {
    const app = await buildServer(build());
    try {
      for (const url of ["/%61dmin/config", "/%61%64%6d%69%6e/config", "/admin/%63onfig"]) {
        const response = await app.inject({
          method: "GET",
          url,
          headers: { authorization: `Bearer ${GENERAL}` },
        });
        // Either the encoded spelling reaches the admin route (401) or it does
        // not match one at all (404); it must never answer with admin data.
        expect([401, 404]).toContain(response.statusCode);
        expect(response.body).not.toContain("\"host\"");
      }
    } finally {
      await app.close();
    }
  });

  it("accepts an admin key on a percent-encoded admin route", async () => {
    const app = await buildServer(build());
    try {
      const response = await app.inject({
        method: "GET",
        url: "/%61dmin/config",
        headers: { authorization: `Bearer ${ADMIN}` },
      });
      expect(response.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });

  it("rejects a general key on an encoded admin mutation", async () => {
    const app = await buildServer(build());
    try {
      for (const [method, url] of [
        ["DELETE", "/%61dmin/sessions"],
        ["POST", "/%61dmin/models/refresh"],
        ["POST", "/%61dmin/upstream/restart"],
      ] as const) {
        const response = await app.inject({
          method,
          url,
          headers: { authorization: `Bearer ${GENERAL}` },
        });
        expect(response.statusCode).toBe(401);
      }
    } finally {
      await app.close();
    }
  });

  it("still answers every admin route for an admin key", async () => {
    const app = await buildServer(build());
    try {
      for (const [method, url] of [
        ["GET", "/admin/status"],
        ["GET", "/admin/config"],
        ["GET", "/admin/sessions"],
        ["POST", "/admin/models/refresh"],
      ] as const) {
        const response = await app.inject({
          method,
          url,
          headers: { authorization: `Bearer ${ADMIN}` },
        });
        expect(response.statusCode).toBe(200);
      }
    } finally {
      await app.close();
    }
  });

  it("uses the Anthropic error envelope for an encoded Anthropic path", async () => {
    const app = await buildServer(build());
    try {
      const response = await app.inject({
        method: "POST",
        url: "/v1/%6dessages",
        headers: { authorization: `Bearer ${GENERAL}`, "content-type": "application/json" },
        payload: { model: "opencode/big-pickle" },
      });
      expect(response.statusCode).toBe(400);
      const body = response.json() as { type?: string; error?: unknown };
      expect(body.type).toBe("error");
      expect(body.error).toBeDefined();
    } finally {
      await app.close();
    }
  });

  it("keeps the OpenAI error envelope for a non-Anthropic path", async () => {
    const app = await buildServer(build());
    try {
      const response = await app.inject({
        method: "POST",
        url: "/v1/messagesfoo",
        headers: { authorization: `Bearer ${GENERAL}`, "content-type": "application/json" },
        payload: {},
      });
      expect(response.statusCode).toBe(404);
      const body = response.json() as { type?: string; error?: unknown };
      expect(body.type).toBeUndefined();
      expect(body.error).toBeDefined();
    } finally {
      await app.close();
    }
  });

  it("still authenticates a general key on a general route", async () => {
    const app = await buildServer(build());
    try {
      const response = await app.inject({
        method: "GET",
        url: "/v1/models",
        headers: { authorization: `Bearer ${GENERAL}` },
      });
      expect(response.statusCode).toBe(200);
    } finally {
      await app.close();
    }
  });
});
