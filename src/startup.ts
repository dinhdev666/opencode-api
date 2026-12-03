/**
 * Operator-facing startup notes.
 *
 * Kept free of side effects so a unit test can assert what an operator is told
 * without booting the gateway or loading `.env`.
 */
import path from "node:path";
import { DEFAULT_API_KEY } from "./config.js";

/**
 * Note printed when the gateway accepts the published development key.
 *
 * That is true both when nothing was configured (so the default was installed)
 * and when `OPENCODE_API_KEYS` lists it explicitly — which is what
 * `.env.example` ships and `pnpm setup` copies into `.env`.
 *
 * The structured log never carries the key itself (AGENTS.md forbids logging
 * credentials); this note is written to stderr instead, and it names the key
 * because it is already public knowledge.
 */
export function defaultApiKeyNote(projectRoot: string): string {
  return (
    `Using the built-in default API key "${DEFAULT_API_KEY}": it is accepted because OPENCODE_API_KEYS ` +
    "is unset or lists it explicitly.\n" +
    `That key is public knowledge (it ships with the project), so replace it in ${path.join(projectRoot, ".env")} ` +
    "before exposing this port to anything but localhost.\n" +
    "Set OPENCODE_ALLOW_NO_AUTH=true to disable authentication entirely on a trusted host."
  );
}
