/**
 * The four completion surfaces must read their shared headers the same way.
 *
 * `x-conversation-id` and `x-opencode-agent` feed `InternalRequest.conversationKey`
 * and `agent`, which `deriveKey()` folds into the sticky-session identity. The
 * header reader was copied into each adapter and only the chat copy trimmed, so the
 * same logical header could key a different session depending on the surface and a
 * padded agent name reached the upstream verbatim. The reader now lives in
 * `src/adapter/common/http.ts`.
 */
import { describe, expect, it } from "vitest";
import { buildServer } from "../src/server.js";
import type { InternalRequest } from "../src/types/internal.js";
import { createTestContext, defaultScript } from "./helpers/context.js";

/** A header value padded with the optional whitespace RFC 9110 allows. */
const PADDED = "  conv-1  ";
const PADDED_AGENT = "  plan  ";

describe("shared request-header parsing across the surfaces", () => {
  it("trims x-conversation-id and x-opencode-agent identically on all four surfaces", async () => {
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({
      script: (request) => defaultScript(request),
      onRun: (request) => captured.push(request),
    });
    const app = await buildServer(ctx);

    try {
      const headers = {
        authorization: "Bearer test-key",
        "content-type": "application/json",
        "x-conversation-id": PADDED,
        "x-opencode-agent": PADDED_AGENT,
      };
      const cases: Array<[string, object]> = [
        ["/v1/chat/completions", { model: "big-pickle", messages: [{ role: "user", content: "hi" }] }],
        ["/v1/completions", { model: "big-pickle", prompt: "hi" }],
        ["/v1/responses", { model: "big-pickle", input: "hi" }],
        ["/v1/messages", { model: "big-pickle", max_tokens: 16, messages: [{ role: "user", content: "hi" }] }],
      ];

      for (const [url, payload] of cases) {
        const response = await app.inject({ method: "POST", url, headers, payload });
        expect(response.statusCode, url).toBe(200);
      }

      // One request per surface, in the order issued above.
      expect(captured.map((request) => request.surface)).toEqual([
        "openai.chat",
        "openai.completions",
        "openai.responses",
        "anthropic.messages",
      ]);
      for (const request of captured) {
        expect(request.conversationKey, request.surface).toBe("conv-1");
        expect(request.agent, request.surface).toBe("plan");
      }
    } finally {
      await app.close();
    }
  });
});
