/**
 * CI, readiness and documentation regressions from the fifth audit pass
 * (`IMPROVEMENT_PROPOSALS.md` D1, D3, D4, D5 and the cached-but-empty readiness
 * finding U-A3).
 *
 * The workflow and document checks read the files as text: the point is the
 * shipped contract, not a loaded module.
 */
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import type { UpstreamStatus } from "../src/upstream/process.js";
import { buildServer } from "../src/server.js";
import { createTestContext } from "./helpers/context.js";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function read(relativePath: string): string {
  return readFileSync(path.join(repoRoot, relativePath), "utf8");
}

describe("D1 the CI merge gate is the documented command", () => {
  it("runs `pnpm verify` instead of re-listing its five steps", () => {
    const workflow = read(".github/workflows/ci.yml");
    // `README.md`, `AGENTS.md` and `CONTRIBUTING.md` name `pnpm verify` as the
    // gate; re-listing the steps let the documentation and CI drift silently.
    expect(workflow).toContain("run: pnpm verify");
    expect(workflow).not.toContain("run: pnpm typecheck");
    expect(workflow).not.toContain("run: pnpm smoke:dist");
    // And the command it runs must still cover the whole gate.
    const scripts = read("package.json");
    expect(scripts).toContain(
      '\"verify\": \"pnpm typecheck && pnpm build && pnpm test && pnpm smoke:dist && pnpm audit --prod\"',
    );
  });
});

describe("D2 a push runs CI on every branch, main included", () => {
  it("triggers on every push and on pull requests into main", () => {
    const workflow = read(".github/workflows/ci.yml");
    // The documented loop is "push the branch, open a pull request"; a push-only-
    // main trigger gave a feature branch no feedback at all.
    // Comments sit between the keys in the shipped file, so compare the effective
    // YAML lines rather than the raw text.
    const effective = workflow
      .split(/\r?\n/)
      .filter((line) => !line.trimStart().startsWith("#"))
      .join("\n");
    expect(effective).toMatch(/\n  push:\n/);
    // A `branches-ignore: [main]` filter hid the one commit no other gate can
    // see — the merge commit — from CI entirely.
    expect(effective).not.toMatch(/branches-ignore:\s*\[main\]/);
    expect(effective).toMatch(/\n  pull_request:\n\s+branches: \[main\]/);
  });

  it("runs the commit-message gate for a main push but not the whole matrix", () => {
    const effective = read(".github/workflows/ci.yml")
      .split(/\r?\n/)
      .filter((line) => !line.trimStart().startsWith("#"))
      .join("\n");
    // The merge commit is the commit nobody else lints, so the gate has to run
    // for it...
    expect(effective).toMatch(
      /- name: Lint the commits pushed to main, merges included\n\s+if: steps\.is-main-push\.outputs\.main == 'true'/,
    );
    expect(effective).toContain("pnpm lint:commits:range");
    // ...while the expensive matrix stays off `main`, because the pull request
    // that produced the merge already ran it.
    const guarded = (effective.match(/if: github\.event_name != 'push' \|\| github\.ref != 'refs\/heads\/main'/g) ?? [])
      .length;
    expect(guarded).toBeGreaterThanOrEqual(3);
  });
});

describe("D3 the image readiness contract is documented where operators look", () => {
  it("explains that the HEALTHCHECK probes /ready and when that fails", () => {
    const readme = read("README.md");
    const docker = readme.slice(readme.indexOf("## Docker usage"));
    expect(docker).toContain("HEALTHCHECK");
    expect(docker).toContain("/ready");
    expect(docker).toMatch(/unhealthy/);
  });
});

describe("D4 the verification preamble names the real last addendum", () => {
  it("points at the 2026-12-09 pass", () => {
    const verification = read("docs/VERIFICATION.md");
    const preamble = verification.slice(0, verification.indexOf("---"));
    const lastAddendum = [...verification.matchAll(/^### Addendum — (.+)$/gm)].at(-1)?.[1] ?? "";
    // The preamble has to name the section it declares authoritative; this test is
    // what stops a new addendum from leaving the pointer one pass behind.
    const lastDate = /(\d{4}-\d{2}-\d{2})/.exec(lastAddendum)?.[1];
    expect(lastDate).toBeDefined();
    expect(preamble).toContain(lastDate);
  });
});

describe("D5 the reference documents describe the code", () => {
  it("describes .env.example's layout honestly", () => {
    expect(read(".env.example")).not.toContain("the uncommented values are the built-in defaults");
  });

  it("does not claim a bare /admin route", () => {
    const configuration = read("docs/CONFIGURATION.md");
    expect(configuration).not.toContain("`/admin` and `/admin/*` accept only these keys");
    expect(configuration).toContain("/admin/*` accepts only these keys");
  });

  it("cross-references the count_tokens section it means", () => {
    const architecture = read("docs/ARCHITECTURE.md");
    expect(architecture).toContain("documented in `docs/API.md` §6");
    expect(architecture).not.toContain("documented in `docs/API.md` §5");
  });
});

describe("U-A3 readiness requires a catalogue that can serve models", () => {
  it("answers 503 when the cached catalogue is empty", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      // Warm the registry so `cached` is defined, then replace it with the empty
      // answer the registry keeps past its retention window.
      await ctx.models.catalog();
      Object.defineProperty(ctx.models, "cached", {
        configurable: true,
        get: () => ({ models: [], providers: [], agents: [], fetchedAt: Date.now() }),
      });
      (ctx.upstream as unknown as { status: () => UpstreamStatus }).status = () => ({ ready: true });

      const response = await app.inject({ method: "GET", url: "/ready" });
      expect(response.statusCode).toBe(503);
      expect(response.json()).toMatchObject({
        status: "unavailable",
        upstream: { ready: false, models: 0, error: "model catalogue is not cached" },
      });
    } finally {
      await app.close();
    }
  });
});