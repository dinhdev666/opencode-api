/**
 * Operational `/admin/*` endpoints.
 *
 * The config view is the only new one; the point of these tests is that it is
 * authenticated and never echoes a secret back to the caller.
 */
import { describe, expect, it } from "vitest";
import { buildServer } from "../src/server.js";
import { createTestContext } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };

describe("GET /admin/config", () => {
  it("requires an API key", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    const response = await app.inject({ method: "GET", url: "/admin/config" });
    expect(response.statusCode).toBe(401);
    expect((response.json() as { error?: unknown }).error).toBeDefined();
    await app.close();
  });

  it("returns the effective configuration with every secret redacted", async () => {
    const ctx = createTestContext({
      config: {
        upstreamUrl: "http://127.0.0.1:20124",
        upstreamPassword: "super-secret-upstream-password",
        agentPermissions: [{ action: "bash", resource: "*", effect: "deny" }],
        modelAliases: { "gpt-4o": "opencode/big-pickle" },
      },
    });
    const app = await buildServer(ctx);
    const response = await app.inject({ method: "GET", url: "/admin/config", headers: AUTH });
    expect(response.statusCode).toBe(200);

    const body = response.json() as Record<string, unknown>;
    const auth = body["auth"] as Record<string, unknown>;
    // The key count and the default-key flag are reported; the keys themselves
    // are not.
    expect(auth["apiKeyCount"]).toBe(1);
    expect(auth["usingDefaultApiKey"]).toBe(false);

    const upstream = body["upstream"] as Record<string, unknown>;
    expect(upstream["url"]).toBe("http://127.0.0.1:20124");
    expect(upstream["passwordConfigured"]).toBe(true);

    const agent = body["agent"] as Record<string, unknown>;
    expect(agent["permissionRuleCount"]).toBe(1);
    const models = body["models"] as Record<string, unknown>;
    expect(models["aliases"]).toEqual(["gpt-4o"]);

    const serialised = response.body;
    expect(serialised).not.toContain("test-key");
    expect(serialised).not.toContain("super-secret-upstream-password");
    expect(serialised).not.toContain("Bearer");
    await app.close();
  });
});