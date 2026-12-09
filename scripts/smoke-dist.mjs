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
 * Exits 0 when `/health` answers 200 *and* the child exits 0 after the SIGTERM
 * the script sends; a non-zero exit code or a shutdown that outlives
 * `SMOKE_SHUTDOWN_TIMEOUT_MS` fails the run too, so the documented clean
 * shutdown has an automated carrier.
 */
import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";

const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const port = Number(process.env["SMOKE_PORT"] ?? 20199);
const timeoutMs = Number(process.env["SMOKE_TIMEOUT_MS"] ?? 20_000);
const shutdownTimeoutMs = Number(process.env["SMOKE_SHUTDOWN_TIMEOUT_MS"] ?? 10_000);

const child = spawn(process.execPath, [path.join(projectRoot, "dist", "index.js")], {
  cwd: projectRoot,
  env: {
    ...process.env,
    HOST: "127.0.0.1",
    PORT: String(port),
    OPENCODE_API_KEYS: "smoke-test-key",
    OPENCODE_AUTOSTART: "false",
    // `silent` is an accepted level (`LOG_LEVELS` in src/config.ts) *and* a
    // pino level, so this quiets the boot without an invalid-value warning.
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

/**
 * Resolve with the child's exit outcome at most `timeoutMs` from now.
 *
 * The `exit` listener is attached synchronously, before the caller signals the
 * child, so an exit that happens during or immediately after `kill()` cannot be
 * missed. `timedOut` distinguishes "still running" from "exited with code null
 * because a signal killed it".
 *
 * A child that ignores SIGTERM would otherwise keep this process alive (the
 * child handle is ref'd), so the watchdog escalates to SIGKILL and releases the
 * handle: the timeout has to *end the run*, not just be reported.
 *
 * @param {number} timeoutMs
 * @returns {Promise<{ code: number | null, signal: NodeJS.Signals | null, timedOut: boolean }>}
 */
function waitForExit(timeoutMs) {
  if (child.exitCode !== null || child.signalCode !== null) {
    return Promise.resolve({ code: child.exitCode, signal: child.signalCode, timedOut: false });
  }
  return new Promise((resolve) => {
    /** @param {number | null} code @param {NodeJS.Signals | null} signal */
    function onExit(code, signal) {
      clearTimeout(timer);
      resolve({ code, signal, timedOut: false });
    }
    const timer = setTimeout(() => {
      child.removeListener("exit", onExit);
      child.kill("SIGKILL");
      child.unref();
      resolve({ code: null, signal: null, timedOut: true });
    }, timeoutMs);
    child.once("exit", onExit);
  });
}

/** Ask the child to shut down; the process exits when its own drain finishes. */
function stopChild() {
  stopRequested = true;
  if (child.exitCode === null) child.kill("SIGTERM");
}

let healthError;
try {
  const response = await waitForHealth();
  const body = await response.json();
  if (body.service !== "opencode-api" || typeof body.version !== "string") {
    throw new Error(`unexpected /health body: ${JSON.stringify(body)}`);
  }
  console.log(`smoke: dist/index.js answered /health with version ${body.version}`);
} catch (error) {
  healthError = error;
}

// I-04: the documented "clean SIGTERM shutdown" was unverified - nothing read
// the exit code, so a failed or hung shutdown still exited 0. Arm the listener
// before the signal, then bound the wait.
const exited = waitForExit(shutdownTimeoutMs);
stopChild();
const outcome = await exited;

if (healthError !== undefined) {
  process.exitCode = 1;
  console.error(`smoke: ${healthError instanceof Error ? healthError.message : String(healthError)}`);
}
// Windows has no POSIX signals: `child.kill("SIGTERM")` terminates the process
// through the OS, so Node reports `signal: "SIGTERM", code: null` and the gateway's
// own drain handler never runs. That is the documented platform behaviour, not a
// failed shutdown — the bound here is the point of the check — so it is accepted
// on Windows only. Everywhere else a death by SIGTERM means the handler did not
// run, which is exactly the failure I-04 exists to catch.
const terminatedByWindowsSignal = process.platform === "win32" && outcome.signal === "SIGTERM" && outcome.code === null;

if (outcome.timedOut) {
  process.exitCode = 1;
  console.error(`smoke: the gateway did not exit within ${shutdownTimeoutMs} ms after SIGTERM`);
} else if (outcome.code !== 0 && !terminatedByWindowsSignal) {
  process.exitCode = 1;
  console.error(
    `smoke: the gateway exited with ${outcome.signal !== null ? `signal ${outcome.signal}` : `code ${outcome.code}`} after SIGTERM`,
  );
} else if (healthError === undefined) {
  console.log("smoke: the gateway shut down cleanly after SIGTERM");
}
