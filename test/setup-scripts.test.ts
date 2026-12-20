/**
 * `scripts/init-env.mjs` and `scripts/smoke.mjs` are plain ESM scripts, not
 * modules the suite can import, so they are driven as subprocesses.
 *
 * The setup tests pin I-01: the "already configured" check has to understand
 * every spelling `dotenv` accepts (`export …=`, the `…: ` separator and the
 * `OPENCODE_API_KEY` alias) and must replace the key in place instead of
 * appending a duplicate that publishes `sk-dummy-123` or overwrites the
 * operator's secret (duplicate keys resolve last-wins).
 *
 * The smoke test pins I-05: the request deadline has to outlive the response
 * head, otherwise a stream that stalls after `200 text/event-stream` hangs the
 * script forever.
 */
import { spawn, spawnSync } from "node:child_process";
import {
  cpSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
  symlinkSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { parse as parseEnv } from "dotenv";
import { afterEach, describe, expect, it } from "vitest";
import { VERSION } from "../src/version.js";

const REPO_ROOT = process.cwd();
const DEFAULT_API_KEY = "sk-dummy-123";
const CUSTOM_API_KEY = "my-real-secret";

const temporaryRoots: string[] = [];

/**
 * A throwaway project root holding the script and `.env.example`.
 *
 * `withNodeModules` links the repository's `node_modules` so the script's
 * `import("dotenv")` resolves exactly like a real checkout; without it the
 * script has to fall back to its inlined parser, which is the case the SEC-15
 * regression exercises.
 */
function makeProject(content: string | undefined, withNodeModules = true): string {
  const root = mkdtempSync(path.join(tmpdir(), "opencode-api-setup-"));
  temporaryRoots.push(root);
  mkdirSync(path.join(root, "scripts"), { recursive: true });
  cpSync(path.join(REPO_ROOT, "scripts", "init-env.mjs"), path.join(root, "scripts", "init-env.mjs"));
  cpSync(path.join(REPO_ROOT, ".env.example"), path.join(root, ".env.example"));
  if (withNodeModules) {
    // A Windows directory symlink needs elevation; a junction does not.
    symlinkSync(
      path.join(REPO_ROOT, "node_modules"),
      path.join(root, "node_modules"),
      process.platform === "win32" ? "junction" : "dir",
    );
  }
  if (content !== undefined) writeFileSync(path.join(root, ".env"), content);
  return root;
}

function runSetup(root: string, args: string[] = []) {
  const result = spawnSync(process.execPath, [path.join(root, "scripts", "init-env.mjs"), ...args], {
    cwd: root,
    encoding: "utf8",
    timeout: 30_000,
  });
  expect(result.error).toBeUndefined();
  return result;
}

function envFile(root: string): string {
  return readFileSync(path.join(root, ".env"), "utf8");
}

/** The lines that assign one of the two accepted spellings. */
function keyLines(content: string): string[] {
  return content.split("\n").filter((line) => /^[ \t]*(?:export[ \t]+)?OPENCODE_API_KEYS?[ \t]*(?:=[ \t]*|:[ \t]+)/.test(line));
}

afterEach(() => {
  while (temporaryRoots.length > 0) {
    const root = temporaryRoots.pop();
    if (root === undefined) continue;
    // Remove the `node_modules` link first: a recursive delete must never be
    // pointed at the checkout's dependencies.
    const linked = path.join(root, "node_modules");
    if (lstatSync(linked, { throwIfNoEntry: false })?.isSymbolicLink()) unlinkSync(linked);
    rmSync(root, { recursive: true, force: true });
  }
});

/**
 * Every spelling `dotenv` reads: the documented variable with both separators,
 * the `export ` prefix, and the `OPENCODE_API_KEY` alias.
 */
const SPELLINGS = [
  { name: "OPENCODE_API_KEYS=", line: `OPENCODE_API_KEYS=${CUSTOM_API_KEY}`, variable: "OPENCODE_API_KEYS" },
  { name: "export OPENCODE_API_KEYS=", line: `export OPENCODE_API_KEYS=${CUSTOM_API_KEY}`, variable: "OPENCODE_API_KEYS" },
  { name: "OPENCODE_API_KEYS: ", line: `OPENCODE_API_KEYS: ${CUSTOM_API_KEY}`, variable: "OPENCODE_API_KEYS" },
  { name: "OPENCODE_API_KEY=", line: `OPENCODE_API_KEY=${CUSTOM_API_KEY}`, variable: "OPENCODE_API_KEY" },
] as const;

describe("I-01 setup sees every spelling of a configured key", () => {
  it.each(SPELLINGS)("leaves a custom `$name` value untouched without --force", ({ line, variable }) => {
    const root = makeProject(`${line}\nOTHER=keep-me\n`);

    const result = runSetup(root);

    expect(result.status).toBe(0);
    // Before the fix an `export`/`:`/alias line was invisible, so the script
    // appended `OPENCODE_API_KEYS=sk-dummy-123` and last-wins parsing then
    // replaced the operator's secret with the published default key.
    expect(envFile(root)).toBe(`${line}\nOTHER=keep-me\n`);
    expect(parseEnv(envFile(root))[variable]).toBe(CUSTOM_API_KEY);
  });

  it.each(SPELLINGS)("rewrites `$name` in place to a random key with --random --force", ({ line, variable }) => {
    const root = makeProject(`${line}\nOTHER=keep-me\n`);

    const result = runSetup(root, ["--random", "--force"]);

    expect(result.status).toBe(0);
    const content = envFile(root);
    expect(keyLines(content)).toHaveLength(1);
    const parsed = parseEnv(content);
    expect(parsed[variable]).toMatch(/^\S+$/);
    expect(parsed[variable]).not.toBe(DEFAULT_API_KEY);
    expect(parsed["OTHER"]).toBe("keep-me");
  });

  it("treats the alias as configured when both spellings are present", () => {
    // `OPENCODE_API_KEYS` is default but the alias carries the real secret: the
    // alias used to be ignored and the default key was published alongside it.
    const root = makeProject(`OPENCODE_API_KEYS=${DEFAULT_API_KEY}\nOPENCODE_API_KEY=${CUSTOM_API_KEY}\n`);

    const result = runSetup(root);

    expect(result.status).toBe(0);
    expect(parseEnv(envFile(root))["OPENCODE_API_KEY"]).toBe(CUSTOM_API_KEY);
  });

  it("replaces both spellings at once when they are both default", () => {
    const root = makeProject(`OPENCODE_API_KEYS=${DEFAULT_API_KEY}\nOPENCODE_API_KEY=${DEFAULT_API_KEY}\n`);

    const result = runSetup(root, ["--random", "--force"]);

    expect(result.status).toBe(0);
    const parsed = parseEnv(envFile(root));
    expect(keyLines(envFile(root))).toHaveLength(2);
    expect(parsed["OPENCODE_API_KEYS"]).toMatch(/^\S+$/);
    expect(parsed["OPENCODE_API_KEY"]).toBe(parsed["OPENCODE_API_KEYS"]);
    expect(parsed["OPENCODE_API_KEYS"]).not.toBe(DEFAULT_API_KEY);
  });

  it("appends exactly one canonical line when the file assigns neither spelling", () => {
    const root = makeProject("FOO=bar\nOPENCODE_API_KEY_HINT=nope\n");

    const result = runSetup(root);

    expect(result.status).toBe(0);
    const content = envFile(root);
    expect(keyLines(content)).toEqual([`OPENCODE_API_KEYS=${DEFAULT_API_KEY}`]);
    expect(parseEnv(content)).toEqual({ FOO: "bar", OPENCODE_API_KEY_HINT: "nope", OPENCODE_API_KEYS: DEFAULT_API_KEY });
  });

  it.skipIf(process.platform === "win32")("keeps writing .env owner-only (0600)", () => {
    const root = makeProject(undefined);

    expect(runSetup(root, ["--random"]).status).toBe(0);

    expect(statSync(path.join(root, ".env")).mode & 0o777).toBe(0o600);
    expect(parseEnv(envFile(root))["OPENCODE_API_KEYS"]).toMatch(/^\S+$/);
  });

  it("behaves the same when the script cannot resolve `dotenv`", () => {
    // A standalone copy (the SEC-15 regression, or this project vendored into
    // another tree) has no `node_modules`; the inlined fallback parser has to
    // agree with `dotenv` on the same spellings.
    const root = makeProject(`export OPENCODE_API_KEYS=${CUSTOM_API_KEY}\n`, false);

    expect(runSetup(root).status).toBe(0);
    expect(envFile(root)).toBe(`export OPENCODE_API_KEYS=${CUSTOM_API_KEY}\n`);

    expect(runSetup(root, ["--random", "--force"]).status).toBe(0);
    const rotated = parseEnv(envFile(root));
    expect(rotated["OPENCODE_API_KEYS"]).toMatch(/^\S+$/);
    expect(rotated["OPENCODE_API_KEYS"]).not.toBe(DEFAULT_API_KEY);
  });
});

describe("I-05 smoke bounds a stream that stalls after the response head", () => {
  /**
   * Run a script asynchronously: `spawnSync` would block this process's event
   * loop, so the fixture server below could never answer the child.
   */
  function runScript(script: string, env: Record<string, string>, timeoutMs: number) {
    return new Promise<{ code: number | null; signal: string | null; stdout: string; timedOut: boolean }>((resolve) => {
      const child = spawn(process.execPath, [path.join(REPO_ROOT, script)], {
        cwd: REPO_ROOT,
        env: { ...process.env, ...env },
      });
      let stdout = "";
      let timedOut = false;
      child.stdout.on("data", (chunk: Buffer) => {
        stdout += chunk.toString("utf8");
      });
      const timer = setTimeout(() => {
        timedOut = true;
        child.kill("SIGKILL");
      }, timeoutMs);
      child.once("close", (code, signal) => {
        clearTimeout(timer);
        resolve({ code, signal, stdout, timedOut });
      });
    });
  }

  it(
    "fails within the stream deadline instead of hanging",
    async () => {
      const server = http.createServer((request, response) => {
        const chunks: Buffer[] = [];
        request.on("data", (chunk: Buffer) => chunks.push(chunk));
        request.on("end", () => {
          const url = request.url ?? "";
          const body = Buffer.concat(chunks).toString("utf8");
          const json = (status: number, payload: unknown) => {
            response.writeHead(status, { "content-type": "application/json" });
            response.end(JSON.stringify(payload));
          };
          if (url === "/health") {
            json(200, { status: "ok" });
          } else if (url === "/v1/models") {
            json(200, { data: [{ id: "test/model" }] });
          } else if (url === "/v1/chat/completions" && body.includes('"stream":true')) {
            // Answer the head and one frame, then never finish: only the request
            // deadline can end this read.
            response.writeHead(200, { "content-type": "text/event-stream" });
            response.write('data: {"choices":[{"delta":{"content":"po"}}]}\n\n');
          } else if (url === "/v1/chat/completions") {
            json(200, {
              choices: [{ message: { content: "pong" }, finish_reason: "stop" }],
              usage: { prompt_tokens: 1, completion_tokens: 1 },
            });
          } else if (url === "/v1/messages") {
            json(200, { content: [{ type: "text", text: "pong" }], stop_reason: "end_turn" });
          } else {
            json(404, { error: { message: "not found" } });
          }
        });
      });
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));

      try {
        const { port } = server.address() as AddressInfo;
        const result = await runScript(
          "scripts/smoke.mjs",
          {
            OPENCODE_API_URL: `http://127.0.0.1:${port}`,
            OPENCODE_API_KEY: "smoke-test-key",
            SMOKE_HEALTH_TIMEOUT_MS: "5000",
            SMOKE_REQUEST_TIMEOUT_MS: "5000",
            SMOKE_STREAM_TIMEOUT_MS: "1000",
          },
          25_000,
        );

        // Before the fix the deadline died with the response head and this run
        // never ended: the harness had to kill it.
        expect(result.timedOut).toBe(false);
        expect(result.code).toBe(1);
        expect(result.signal).toBeNull();
        expect(result.stdout).toContain("PASS  GET /health");
        expect(result.stdout).toContain("FAIL  POST /v1/chat/completions (streaming)");
        expect(result.stdout).toContain("timed out after 1000ms");
      } finally {
        server.closeAllConnections();
        await new Promise<void>((resolve) => server.close(() => resolve()));
      }
    },
    30_000,
  );
});

// ------------------------------------------------------------------- P-20 ---

describe("P-20 the repository gate and the release tag", () => {
  const packageJson = JSON.parse(readFileSync(path.join(REPO_ROOT, "package.json"), "utf8")) as {
    version?: unknown;
    scripts?: Record<string, string>;
  };

  it("exposes the whole merge gate as `pnpm verify`", () => {
    expect(packageJson.scripts?.["verify"]).toBe(
      "pnpm typecheck && pnpm build && pnpm test && pnpm smoke:dist && pnpm audit --prod",
    );
  });

  it("keeps package.json.version equal to the version the gateway reports", () => {
    // docs/CONFIGURATION.md, /health and the publish workflow all read one of
    // these two; a release that bumps only one publishes an image reporting the
    // previous version.
    expect(packageJson.version).toBe(VERSION);
  });

  it("ignores every .env.* file while keeping the shipped template", () => {
    const lines = readFileSync(path.join(REPO_ROOT, ".gitignore"), "utf8")
      .split(/\r?\n/)
      .map((line) => line.trim());
    expect(lines).toContain(".env.*");
    // A negation only works after the ignore it re-includes, so `.env.example`
    // must be re-included *below* `.env.*` — otherwise the template that
    // `pnpm setup` copies is untracked.
    expect(lines.indexOf("!.env.example")).toBeGreaterThan(lines.indexOf(".env.*"));
  });

  it("lists the dist smoke test and the production audit in the pull request template", () => {
    const template = readFileSync(path.join(REPO_ROOT, ".github", "PULL_REQUEST_TEMPLATE.md"), "utf8");
    expect(template).toContain("`pnpm smoke:dist`");
    expect(template).toContain("`pnpm audit --prod`");
  });

  it("checks the pushed tag against package.json.version before publishing", () => {
    const workflow = readFileSync(path.join(REPO_ROOT, ".github", "workflows", "publish.yml"), "utf8");
    // Only the tag's syntax used to be validated, so `v2.0.0` published an image
    // reporting 1.0.0. The comparison is a plain shell step: no new action may
    // be introduced into a workflow that holds a Docker Hub token.
    expect(workflow).toContain("name: Check the tag against package.json");
    expect(workflow).toContain("require('./package.json')");
    expect(workflow).toContain('"v$version" != "$TAG"');
  });
});

// ------------------------------------------------------------------- P-21 ---

describe("P-21 `pnpm test:all` refuses to degrade to a unit-only run", () => {
  it("exits 1 and names both variables when the integration environment is unset", () => {
    // The wrapper exists so a full run can never be mistaken for a unit-only one.
    // Nothing asserted the refusal, so a regression that made it exit 0 on a
    // missing gateway would have gone unnoticed while CI stayed green.
    const env = { ...process.env };
    env["OPENCODE_API_URL"] = "";
    env["OPENCODE_API_KEY"] = "";

    const result = spawnSync(process.execPath, [path.join(REPO_ROOT, "scripts", "test-all.mjs")], {
      cwd: REPO_ROOT,
      env,
      encoding: "utf8",
      timeout: 30_000,
    });

    expect(result.error).toBeUndefined();
    expect(result.status).toBe(1);
    expect(result.stderr).toContain("OPENCODE_API_URL");
    expect(result.stderr).toContain("OPENCODE_API_KEY");
    // It must stop before running anything: no vitest output on stdout.
    expect(result.stdout).not.toContain("Test Files");
  });
});
