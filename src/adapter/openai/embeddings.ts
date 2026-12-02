/**
 * OpenAI-compatible embeddings surface.
 *
 * OpenCode exposes chat models only, so the endpoint is registered to answer
 * with an explicit `501 not_implemented_error` instead of a confusing 404.
 */
import type { FastifyInstance } from "fastify";
import type { AppContext } from "../../context.js";
import { ApiError } from "../../errors.js";

export function registerOpenAiEmbeddingRoutes(app: FastifyInstance, ctx: AppContext): void {
  app.post("/v1/embeddings", async () => {
    ctx.log.debug({ surface: "openai.embeddings" }, "embeddings request rejected: unsupported by OpenCode");
    throw ApiError.notImplemented(
      "Embeddings are not supported: the OpenCode runtime does not expose an embedding model.",
      { code: "not_implemented_error" },
    );
  });
}
