/**
 * Guards for the CI, tooling and reference-document invariants that had already
 * drifted once. They read the shipped files as text — the contract is the
 * workflow, the Dockerfile and the documentation, not a loaded module — except
 * for the commitlint check, which has to load the installed lint package to
 * prove the configured rules exist.
 *
 * Each case here corresponds to a defect this round fixed:
 *
 * * `commitlint.config.mjs` extends a config whose rules must be implemented by
 *   the installed `@commitlint/cli`. Dependabot bumped only the config package
 *   and the commit-lint job died with `RangeError: Found rules without
 *   implementation: header-breaking-change` — a raw stack trace that reads like
 *   a malformed commit message.
 * * Every `uses:` in a workflow must stay pinned to a 40-hex commit SHA, which
 *   the workflow comment requires but nothing enforced.
 * * `docs/API.md`'s surface table and its headline endpoint count had drifted
 *   from the router: `/v1/responses/input_tokens` was registered, served and
 *   documented in its own section, but missing from the table.
 * * The container base image and the CI matrix have to agree, so the runtime an
 *   operator is told to use is the one the suite actually exercises.
 */
import { execFileSync } from "node:child_process";
import { readdirSync } from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { readRepoFile as read, registeredRoutes, repoRoot } from "./helpers/source-inventory.js";

const workflowDir = path.join(repoRoot, ".github/workflows");
const workflowFiles = readdirSync(workflowDir).filter((name) => name.endsWith(".yml"));

/** `KEY=value` for every uncommented assignment in the shipped env template. */
function activeEnvAssignments(): string[] {
  return read(".env.example")
    .split("\n")
    .map((line) => line.trim())
    .filter((line) => /^[A-Z][A-Z0-9_]*=/.test(line));
}

/** Every `| \`METHOD\` | \`/path\` | …` row of `docs/API.md`'s opening table. */
function documentedSurfaceRoutes(): string[] {
  const api = read("docs/API.md");
  const table = api.slice(0, api.indexOf("## 1."));
  const routes: string[] = [];
  for (const match of table.matchAll(/^\|\s*`(GET|POST|PUT|DELETE|PATCH)`\s*\|\s*`(\/[^`]+)`\s*\|/gm)) {
    const method = match[1];
    const routePath = match[2];
    if (method === undefined || routePath === undefined) continue;
    routes.push(`${method} ${routePath}`);
  }
  return routes.sort();
}

describe("commitlint runs with rules the installed CLI implements", () => {
  // A mismatch between `@commitlint/config-conventional` and `@commitlint/cli`
  // makes the linter throw instead of reporting a lint result, so the message
  // the operator sees says nothing about their commit. Loading the config
  // through the installed CLI turns that into an ordinary test failure.
  it("lints a well-formed message instead of throwing", () => {
    const config = `export default ${JSON.stringify({
      extends: ["@commitlint/config-conventional"],
    })};`;
    let output = "";
    try {
      output = execFileSync("node", [path.join(repoRoot, "node_modules/@commitlint/cli/cli.js")], {
        cwd: repoRoot,
        input: "feat(server): keep the commit linter loadable\n",
        encoding: "utf8",
        stdio: ["pipe", "pipe", "pipe"],
        env: { ...process.env, NODE_OPTIONS: "" },
      });
    } catch (error) {
      const failure = error as { stdout?: string; stderr?: string };
      throw new Error(
        `the installed commitlint pair cannot load the configured rules:\n${failure.stdout ?? ""}\n${failure.stderr ?? ""}`,
      );
    }
    expect(output).not.toContain("RangeError");
    expect(config).toContain("@commitlint/config-conventional");
  });

  it("pins both commitlint packages to the same major", () => {
    const manifest = JSON.parse(read("package.json")) as {
      devDependencies: Record<string, string>;
    };
    const cli = manifest.devDependencies["@commitlint/cli"] ?? "";
    const config = manifest.devDependencies["@commitlint/config-conventional"] ?? "";
    const major = (range: string): string => range.replace(/^[^\d]*/, "").split(".")[0] ?? "";
    expect(major(cli)).not.toBe("");
    expect(major(config)).toBe(major(cli));
  });
});

/**
 * `commitlint`'s built-in default ignores skip `Merge branch …`,
 * `Merge pull request …`, `Revert …` and the other non-conventional subjects git
 * writes itself (see `@commitlint/is-ignored/lib/defaults.js`). That is why a
 * merge commit was never linted by anything: it is exempt at the rule level *and*
 * `main` was outside the `push` trigger. Both gaps are closed by
 * `scripts/lint-commit-range.mjs`, which loads the project rules with
 * `defaultIgnores: false`.
 */
describe("merge commits are linted like any other commit", () => {
  /** Run the range linter against one literal subject and capture its verdict. */
  function lintSubject(subject: string): { status: number; output: string } {
    try {
      const output = execFileSync(
        "node",
        [path.join(repoRoot, "scripts/lint-commit-range.mjs"), "--message", subject],
        { cwd: repoRoot, encoding: "utf8", stdio: ["pipe", "pipe", "pipe"] },
      );
      return { status: 0, output };
    } catch (error) {
      const failure = error as { status?: number; stdout?: string; stderr?: string };
      return { status: failure.status ?? 1, output: `${failure.stdout ?? ""}${failure.stderr ?? ""}` };
    }
  }

  it("rejects the subject git writes for a merge", () => {
    // The exact message that reached `main` while every workflow was green.
    const result = lintSubject("Merge branch 'fix/audit-eighth-pass'");
    expect(result.status, result.output).toBe(1);
    expect(result.output).toContain("subject-empty");
  });

  it("accepts a conventional merge subject", () => {
    const result = lintSubject("chore(release): merge the eighth audit pass");
    expect(result.status, result.output).toBe(0);
  });

  it("keeps the linter loading the project rules rather than its own copy", () => {
    // A hand-rolled regex guard would drift from `commitlint.config.mjs`; the
    // script has to reject a scope the config does not list.
    const result = lintSubject("fix(not-a-real-scope): tighten the guard");
    expect(result.status, result.output).toBe(1);
    expect(result.output).toContain("scope-enum");
  });

  it("is wired into the workflow and the package scripts", () => {
    const workflow = read(".github/workflows/ci.yml");
    expect(workflow).toContain("lint:commits:range");
    // `main` pushes have to reach the workflow at all, or the merge commit is
    // never seen by CI. `branches-ignore: [main]` is what used to hide it.
    expect(workflow).not.toMatch(/branches-ignore:\s*\[main\]/);
    expect(read("package.json")).toContain("lint:commits:range");
  });
});

describe("workflow actions stay pinned to a commit SHA", () => {
  it("finds a workflow to check", () => {
    expect(workflowFiles.length).toBeGreaterThan(0);
  });

  it("never uses a floating tag or branch for an action", () => {
    for (const file of workflowFiles) {
      const lines = read(`.github/workflows/${file}`).split("\n");
      lines.forEach((line, index) => {
        const match = /^\s*(?:-\s*)?uses:\s*(\S+)/.exec(line);
        if (match === null) return;
        const reference = match[1] ?? "";
        // A local composite action (`./…`) carries no tag at all.
        if (reference.startsWith("./")) return;
        expect(reference, `.github/workflows/${file}:${index + 1} uses ${reference}`).toMatch(
          /@[0-9a-f]{40}$/,
        );
      });
    }
  });

  it("keeps Dependabot maintaining the workflow pins", () => {
    expect(read(".github/dependabot.yml")).toContain("package-ecosystem: github-actions");
  });
});

describe("the container base image matches the tested runtime", () => {
  it("builds every stage from the Node major the CI matrix covers", () => {
    const baseImages = [...read("Dockerfile").matchAll(/^FROM\s+node:(\d+)\S*/gm)].map(
      (match) => match[1] ?? "",
    );
    expect(baseImages.length).toBeGreaterThan(0);
    const majors = new Set(baseImages);
    expect(majors.size, "every stage must use one Node major").toBe(1);

    const matrix = /node:\s*\[([^\]]*)\]/.exec(read(".github/workflows/ci.yml"));
    expect(matrix, "the CI matrix node list must be parseable").not.toBeNull();
    const tested = [...(matrix?.[1] ?? "").matchAll(/"(\d+)\.x"/g)].map((match) => match[1] ?? "");
    expect(tested.length).toBeGreaterThan(0);
    for (const major of majors) {
      expect(tested, `the image ships Node ${major}, which the matrix must test`).toContain(major);
    }
  });

  it("installs pnpm without relying on a tool Node has started removing", () => {
    // `corepack` is absent from Node 25, so a base-image major bump — exactly
    // what Dependabot proposes — failed the build with `corepack: not found`.
    // The check is for the instruction, not the word: the comment above the
    // install explains why corepack is not used.
    expect(read("Dockerfile")).not.toMatch(/^\s*RUN\s+corepack\b/m);
  });

  it("documents the same Node base image it builds", () => {
    const major = /^FROM\s+node:(\d+)/m.exec(read("Dockerfile"))?.[1] ?? "";
    expect(major).not.toBe("");
    expect(read("README.md")).toContain(`node:${major}-bookworm-slim`);
  });
});

describe("CI cancels superseded work and does not repeat the production audit", () => {
  it("cancels every ref except main, matching the concurrency comment", () => {
    const workflow = read(".github/workflows/ci.yml");
    expect(workflow).toContain("cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}");
    expect(workflow).not.toContain("cancel-in-progress: ${{ github.event_name == 'pull_request' }}");
    expect(workflow).toMatch(/a new push cancels the previous run on every ref/);
  });

  it("runs the production audit once, on the oldest Ubuntu matrix entry", () => {
    const manifest = JSON.parse(read("package.json")) as { scripts?: Record<string, string> };
    expect(manifest.scripts?.["verify"]).toBe(
      "pnpm typecheck && pnpm build && pnpm test && pnpm smoke:dist && pnpm audit --prod",
    );
    expect(manifest.scripts?.["verify:ci"]).toBe("pnpm typecheck && pnpm build && pnpm test && pnpm smoke:dist");

    const workflow = read(".github/workflows/ci.yml");
    const gate = workflow.slice(workflow.indexOf("      - name: The documented merge gate (pnpm verify)"));
    expect(gate).toMatch(/if: matrix\.node == '22\.x'\n\s+run: pnpm verify\n/);
    expect(gate).toMatch(/if: matrix\.node != '22\.x'\n\s+run: pnpm verify:ci\n/);
    expect(gate).toContain("The documented merge gate (pnpm verify:ci)");
    // The literal audit command belongs to `pnpm verify`; no job may repeat it.
    expect(workflow).not.toContain("pnpm audit --prod");
    expect(workflow).not.toMatch(/run: pnpm verify\n\s+.*\n\s+.*run: pnpm verify/);
  });

  it("builds the CI image with BuildKit and the GitHub Actions layer cache", () => {
    const workflow = read(".github/workflows/ci.yml");
    const dockerJob = workflow.slice(workflow.indexOf("  docker:"));
    expect(dockerJob).toContain("docker buildx build");
    expect(dockerJob).toContain("--cache-from type=gha");
    expect(dockerJob).toContain("--cache-to type=gha,mode=max");
  });
});

describe("hard performance budgets run in a dedicated benchmark job", () => {
  it("exposes the benchmark and keeps it out of the required unit gate", () => {
    const manifest = JSON.parse(read("package.json")) as { scripts?: Record<string, string> };
    expect(manifest.scripts?.["bench:perf"]).toBe("tsx scripts/bench-perf.mjs");
    const workflow = read(".github/workflows/ci.yml");
    expect(workflow).toContain("name: Performance benchmarks");
    expect(workflow).toContain("run: pnpm bench:perf");
  });
});

/**
 * The Node floor declared in `package.json`.
 *
 * Four statements of the same requirement had drifted apart: the manifest said
 * `>=20.11.0`, `CONTRIBUTING.md` repeated "Node.js >= 20.11", `README.md` and
 * the CI matrix required 22.x, and `docs/VERIFICATION.md` already recorded that
 * the manifest had been raised. The manifest floor is also unusable on its own
 * terms: seventeen entries in `pnpm-lock.yaml` — starting with
 * `@commitlint/cli@21.3.0`, which `pnpm lint:commits` loads — declare
 * `node >= 22.12.0`, so a contributor who believed `engines.node` installed onto
 * a runtime that cannot run the tooling.
 */
function declaredNodeFloor(): string {
  const manifest = JSON.parse(read("package.json")) as { engines?: { node?: unknown } };
  const range = manifest.engines?.node;
  expect(typeof range, "package.json must declare engines.node").toBe("string");
  return String(range);
}

/** `major.minor` from `>=22.12.0`; the patch level is not compared. */
function floorMajorMinor(range: string): [number, number] {
  const match = /(\d+)\.(\d+)/.exec(range);
  expect(match, `cannot parse a version floor out of "${range}"`).not.toBeNull();
  return [Number(match?.[1]), Number(match?.[2])];
}

describe("the declared Node floor matches the tested runtime", () => {
  it("never advertises a Node release older than the CI matrix minimum", () => {
    const matrix = /node:\s*\[([^\]]*)\]/.exec(read(".github/workflows/ci.yml"));
    expect(matrix, "the CI matrix node list must be parseable").not.toBeNull();
    const tested = [...(matrix?.[1] ?? "").matchAll(/"(\d+)\.x"/g)].map((match) =>
      Number(match[1] ?? "0"),
    );
    expect(tested.length).toBeGreaterThan(0);
    const oldestTested = Math.min(...tested);

    const [major] = floorMajorMinor(declaredNodeFloor());
    expect(major).toBeGreaterThanOrEqual(oldestTested);
  });

  it("declares a floor the installed toolchain can actually run on", () => {
    // The lockfile records the floor of every resolved package. The declared
    // range has to satisfy the highest one, or `pnpm lint:commits` and friends
    // fail on a runtime the manifest said was supported.
    const floors = [...read("pnpm-lock.yaml").matchAll(/engines:\s*\{[^}]*node:\s*'>=(\d+\.\d+\.\d+)'/g)].map(
      (match) => match[1] ?? "0.0.0",
    );
    expect(floors.length, "the lockfile must record engine floors").toBeGreaterThan(0);
    const highest = floors
      .map((floor) => floor.split(".").map(Number) as [number, number, number])
      .sort((a, b) => b[0] - a[0] || b[1] - a[1] || b[2] - a[2])[0] ?? [0, 0, 0];

    const [major, minor] = floorMajorMinor(declaredNodeFloor());
    expect(
      major > highest[0] || (major === highest[0] && minor >= highest[1]),
      `engines.node is ${declaredNodeFloor()} but the lockfile requires >=${highest.join(".")}`,
    ).toBe(true);
  });

  it("documents the same floor in CONTRIBUTING.md", () => {
    const [major, minor] = floorMajorMinor(declaredNodeFloor());
    // The prose is wrapped, so it is re-joined before matching.
    const prose = read("CONTRIBUTING.md").replace(/\s+/g, " ");
    expect(prose).toMatch(new RegExp(`Node\\.js >= ${major}\\.${minor}`));
  });
});

describe("the reported version matches the manifest", () => {
  it("keeps src/version.ts in step with package.json", () => {
    // `VERSION` is compiled into `dist/`, so `dist/` answers it without reading
    // the manifest. Bumping one without the other published an image whose
    // `/health` reported the previous release while every test stayed green:
    // `docs-consistency.test.ts` compares the documented example with the *live*
    // body, so both drifted together.
    const manifest = JSON.parse(read("package.json")) as { version?: unknown };
    const constant = /export const VERSION = "([^"]+)"/.exec(read("src/version.ts"))?.[1];
    expect(constant, "src/version.ts must export a literal VERSION").toBeDefined();
    expect(constant).toBe(manifest.version);
  });

  it("gates the release on the version constant, not only the manifest", () => {
    const publish = read(".github/workflows/publish.yml");
    expect(publish).toContain("src/version.ts");
  });
});

describe("the documented surface table lists every registered route", () => {
  it("parses a table out of docs/API.md", () => {
    expect(documentedSurfaceRoutes().length).toBeGreaterThanOrEqual(9);
  });

  it("names exactly the model-facing routes the adapters register", () => {
    const registered = registeredRoutes().filter((route) => route.includes(" /v1/"));
    expect(documentedSurfaceRoutes().filter((route) => route.includes(" /v1/"))).toEqual(registered);
  });

  it("states the endpoint and spelling counts the table actually has", () => {
    const api = read("docs/API.md");
    // The sentence is wrapped across lines, so it is re-joined before matching.
    const prose = api.slice(0, api.indexOf("## 1.")).replace(/\s+/g, " ");
    const sentence = /exposes (\w+) model-facing endpoints.*?\((\w+) route spellings/.exec(prose);
    expect(sentence, "the endpoint-count sentence must be parseable").not.toBeNull();
    const words: Record<string, number> = { one: 1, two: 2, three: 3, four: 4, five: 5, six: 6, seven: 7, eight: 8, nine: 9, ten: 10, eleven: 11, twelve: 12 };
    const spellings = registeredRoutes().filter((route) => route.includes(" /v1/"));
    const documentedCount = words[(sentence?.[1] ?? "").toLowerCase()] ?? 0;
    const documentedSpellings = words[(sentence?.[2] ?? "").toLowerCase()] ?? 0;
    // The model lookup is one endpoint served by two spellings (`{id}` and the
    // wildcard), so endpoints = spellings - 1.
    expect(documentedCount).toBe(spellings.length - 1);
    expect(documentedSpellings).toBe(spellings.length);
  });
});

describe(".env.example describes itself correctly", () => {
  it("names the number of active assignments it actually contains", () => {
    const template = read(".env.example");
    const active = activeEnvAssignments();
    // The prose is wrapped across lines, so the paragraph is re-joined before
    // matching.
    const prose = template
      .split("\n")
      .map((line) => line.replace(/^#\s?/, ""))
      .join(" ")
      .replace(/\s+/g, " ");
    const claim = /sets the (\w+) defaults that are active/.exec(prose);
    expect(claim, "the prose must state how many defaults are active").not.toBeNull();
    const words: Record<string, number> = { one: 1, two: 2, three: 3, four: 4, five: 5, six: 6 };
    expect(active.length).toBeGreaterThan(0);
    expect(active.length).toBe(words[(claim?.[1] ?? "").toLowerCase()] ?? -1);
  });
});
