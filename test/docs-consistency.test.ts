/**
 * D1 — the environment-variable documentation must not drift from `src/config.ts`.
 *
 * `docs/CONFIGURATION.md` states that its table "is derived from
 * `src/config.ts`; `src/config.ts` reads no other variable", and `AGENTS.md`
 * requires a new variable to land in `src/config.ts`, `.env.example` and
 * `docs/CONFIGURATION.md` in the same change. Nothing enforced either rule: a
 * variable could be added to the code, or deleted from a document, with CI
 * still green.
 *
 * The sources are read as text on purpose. Importing `src/config.ts` would
 * execute the module, and the guard must observe the call sites rather than a
 * loaded configuration.
 */
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function read(relativePath: string): string {
  return readFileSync(path.join(repoRoot, relativePath), "utf8");
}

/**
 * A name read through one of `src/config.ts`'s `env*` helpers. The helper
 * suffix is optional so the plain `env()` reads count too, and `\b` plus the
 * lowercase spelling keeps `warnInvalidEnv("...")` out of the set.
 */
const ENV_READ = /\benv(?:Str|OptStr|Int|Bool|List)?\(\s*"([A-Z][A-Z0-9_]*)"/g;

/** A token that reads as an environment-variable name in documentation. */
const DOCUMENTED_NAME = /\b(?:OPENCODE_[A-Z0-9_]+|HOST|PORT)\b/g;

/** The variables `src/config.ts` reads. */
function codeVariables(): Set<string> {
  const names = new Set<string>();
  for (const match of read("src/config.ts").matchAll(ENV_READ)) {
    const name = match[1];
    if (name !== undefined) names.add(name);
  }
  return names;
}

/** The variables a document mentions. */
function documentedVariables(markdown: string): Set<string> {
  // `[[OPENCODE_TOOL_CALL]]` is a prompt envelope echoed in the documentation,
  // not an environment variable; drop the sentinels before scanning.
  const text = markdown.replace(/\[\[[^\]]*\]\]/g, "");
  const names = new Set<string>();
  for (const match of text.matchAll(DOCUMENTED_NAME)) {
    const name = match[0];
    if (name !== undefined) names.add(name);
  }
  return names;
}

/** The names of `expected` that `present` does not contain, sorted for a readable diff. */
function missing(expected: ReadonlySet<string>, present: ReadonlySet<string>): string[] {
  return [...expected].filter((name) => !present.has(name)).sort();
}

/** The README's `## Configuration summary` section, up to the next level-2 heading. */
function configurationSummary(markdown: string): string {
  const start = markdown.indexOf("## Configuration summary");
  if (start < 0) throw new Error("README.md has no '## Configuration summary' section");
  const end = markdown.indexOf("\n## ", start + 1);
  return end < 0 ? markdown.slice(start) : markdown.slice(start, end);
}

const CODE_VARIABLES = codeVariables();
const ENV_EXAMPLE = documentedVariables(read(".env.example"));
const CONFIGURATION_DOC = documentedVariables(read("docs/CONFIGURATION.md"));
const README_TEXT = read("README.md");

describe("environment-variable documentation", () => {
  it("finds the variables src/config.ts reads", () => {
    // A broken extraction must not turn every check below into a silent no-op.
    expect(CODE_VARIABLES.size).toBeGreaterThanOrEqual(40);
    for (const name of ["HOST", "PORT", "OPENCODE_API_KEYS", "OPENCODE_WORKDIR"]) {
      expect(CODE_VARIABLES.has(name), `${name} was not parsed out of src/config.ts`).toBe(true);
    }
  });

  it("documents every variable from src/config.ts in .env.example", () => {
    expect(missing(CODE_VARIABLES, ENV_EXAMPLE)).toEqual([]);
  });

  it("documents every variable from src/config.ts in docs/CONFIGURATION.md", () => {
    expect(missing(CODE_VARIABLES, CONFIGURATION_DOC)).toEqual([]);
  });

  it("names every variable from src/config.ts in README.md", () => {
    // The README table is deliberately a summary and delegates completeness to
    // `docs/CONFIGURATION.md`, so the guard is that the document names every
    // variable somewhere. A variable a reader cannot discover is drift too.
    expect(missing(CODE_VARIABLES, documentedVariables(README_TEXT))).toEqual([]);
  });

  it("documents no variable that src/config.ts does not read", () => {
    // `OPENCODE_API_URL` is read by `scripts/smoke.mjs` and the integration
    // suite, not by the configuration module; it is documented in the README's
    // Development section, so only the configuration table and the two
    // exhaustive files are checked here.
    expect(missing(ENV_EXAMPLE, CODE_VARIABLES)).toEqual([]);
    expect(missing(CONFIGURATION_DOC, CODE_VARIABLES)).toEqual([]);
    expect(missing(documentedVariables(configurationSummary(README_TEXT)), CODE_VARIABLES)).toEqual([]);
  });
});
