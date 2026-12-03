#!/usr/bin/env node
/**
 * Boot the built gateway and probe its public liveness endpoint.
 *
 * This is the only check that exercises `dist/` exactly as it ships: `pnpm test`
 * runs the TypeScript sources through vitest, so a broken emit, a missing `.js`
 * extension at runtime or a bad ESM interop would reach production unnoticed.
 * It needs no OpenCode CLI and no network beyond loopback:
 *
 *   - `OPENCODE_AUTOSTART=false` stops the gateway from spawning `opencode serve`,
 *     and `OPENCODE_SERVER_URL` stays unset, so startup never touches upstream.
 *   - `/health` is public and unauthenticated by design.
 *
 * Exits 0 when `/health` answers 200, 1 otherwise.
 */
import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";

const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const port = Number(process.env["SMOKE_PORT"] ?? 20199);
const timeoutMs = Number(process.env["SMOKE_TIMEOUT_MS"] ?? 20_000);

const child = spawn(process.execPath, [path.join(projectRoot, "dist", "index.js")], {
  cwd: projectRoot,
  env: {
    ...process.env,
    HOST: "127.0.0.1",
    PORT: String(port),
    OPENCODE_API_KEYS: "smoke-test-key",
    OPENCODE_AUTOSTART: "false",
    OPENCODE_LOG_LEVEL: "silent",
    OPENCODE_METRICS_ENABLED: "false",
    OPENCODE_DATA_DIR: path.join(projectRoot, ".opencode-api", "smoke"),
    OPENCODE_WORKDIR: path.join(projectRoot, ".opencode-api", "smoke-workspace"),
  },
  stdio: ["ignore", "inherit", "inherit"],
});

let stopRequested = false;

/**
 * Resolve when the liveness endpoint answers, reject on a timeout.
 *
 * @returns {Promise<Response>}
 */
async function waitForHealth() {
  const deadline = Date.now() + timeoutMs;
  let lastError = "no attempt made";
  while (!stopRequested && Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`the gateway exited with code ${child.exitCode} before becoming healthy`);
    }
    try {
      const response = await fetch(`http://127.0.0.1:${port}/health`, { signal: AbortSignal.timeout(2_000) });
      if (response.ok) return response;
      lastError = `HTTP ${response.status}`;
    } catch (error) {
      lastError = error instanceof Error ? error.message : String(error);
    }
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  throw new Error(`/health did not answer 200 within ${timeoutMs} ms (last attempt: ${lastError})`);
}

/** Ask the child to shut down; the process exits when its own drain finishes. */
function stopChild() {
  stopRequested = true;
  if (child.exitCode === null) child.kill("SIGTERM");
}

try {
  const response = await waitForHealth();
  const body = await response.json();
  if (body.service !== "opencode-api" || typeof body.version !== "string") {
    throw new Error(`unexpected /health body: ${JSON.stringify(body)}`);
  }
  console.log(`smoke: dist/index.js answered /health with version ${body.version}`);
  process.exitCode = 0;
} catch (error) {
  process.exitCode = 1;
  console.error(`smoke: ${error instanceof Error ? error.message : String(error)}`);
} finally {
  stopChild();
}
