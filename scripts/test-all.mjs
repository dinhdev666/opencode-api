#!/usr/bin/env node
/**
 * Run the whole test suite: the unit tests **and** the live integration suite.
 *
 * `vitest run` would do both on its own, but `test/integration/live.test.ts`
 * skips itself when `OPENCODE_API_URL` and `OPENCODE_API_KEY` are unset, so
 * `pnpm test:all` used to be exactly `pnpm test` while promising more. This
 * wrapper makes the gate explicit and loud:
 *
 *   pnpm test        unit tests only; no gateway, credentials or CLI needed
 *   pnpm test:all    unit + integration; requires a running gateway
 *
 * Exits 1 with instructions when the integration environment is incomplete,
 * otherwise with vitest's own exit code.
 */
import { spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath } from "node:url";

const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

/** The two variables the integration suite gates itself on. */
const GATE = ["OPENCODE_API_URL", "OPENCODE_API_KEY"];
const missing = GATE.filter((name) => (process.env[name] ?? "").trim() === "");

if (missing.length > 0) {
  console.error(
    [
      `test:all: ${missing.join(" and ")} must be set, otherwise the integration suite`,
      "skips itself and this run would not be a full run.",
      "",
      "Start the gateway first (pnpm build && pnpm start), then point the suite at it:",
      "",
      "  OPENCODE_API_URL=http://127.0.0.1:20123 \\",
      "  OPENCODE_API_KEY=<one of OPENCODE_API_KEYS> \\",
      "  pnpm test:all",
      "",
      "Use `pnpm test` for the unit suite alone.",
    ].join("\n"),
  );
  process.exit(1);
}

const vitestEntry = createRequire(import.meta.url).resolve("vitest/vitest.mjs");
const result = spawnSync(process.execPath, [vitestEntry, "run"], { cwd: projectRoot, stdio: "inherit" });

if (result.error !== undefined) {
  console.error(`test:all: could not start vitest: ${result.error.message}`);
  process.exit(1);
}

process.exit(result.status ?? 1);
