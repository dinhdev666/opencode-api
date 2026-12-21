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
 * The same idea is applied to the two other reference lists that had drifted
 * once already: the `GET /` endpoint index in `docs/API.md` must name exactly
 * the routes the server registers (P-14), and every metric series in
 * `src/metrics/registry.ts` must be documented in `docs/API.md` (P-15).
 *
 * The sources are read as text on purpose. Importing `src/config.ts` would
 * execute the module, and the guard must observe the call sites rather than a
 * loaded configuration; the route and metric inventories are likewise read from
 * their declaring modules.
 */
import { describe, expect, it } from "vitest";
import { buildServer } from "../src/server.js";
import { SERVICE_NAME, VERSION } from "../src/version.js";
import { createTestContext } from "./helpers/context.js";
import { readRepoFile as read, registeredRoutes } from "./helpers/source-inventory.js";

/**
 * A name read through one of `src/config.ts`'s `env*` helpers. The helper
 * suffix is optional so the plain `env()` reads count too, and `\b` plus the
 * lowercase spelling keeps `warnInvalidEnv("...")` out of the set.
 */
const ENV_READ = /\benv(?:Str|OptStr|Int|Bool|List|LogLevel|Enum)?\(\s*"([A-Z][A-Z0-9_]*)"/g;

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

  it("gives every variable a row in the README configuration summary", () => {
    // The check above scans the whole file, so a variable could stay absent from
    // the summary table as long as it appeared in one sentence anywhere. The
    // table is what a reader treats as the configuration reference, so the table
    // itself has to name every variable — `OPENCODE_METRICS_PUBLIC` and
    // `OPENCODE_ALLOWED_FILE_ROOTS` were missing from it.
    const table = configurationSummary(README_TEXT);
    const rows = table
      .split("\n")
      .filter((line) => /^\|\s*`/.test(line));
    expect(rows.length, "the summary table must have rows").toBeGreaterThan(10);
    expect(missing(CODE_VARIABLES, documentedVariables(table))).toEqual([]);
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

// ------------------------------------------------------------------- P-14 ---

/** The JSON block of the `GET /` example in `docs/API.md`, as written. */
function documentedIndexBlock(markdown: string): string {
  const heading = markdown.indexOf("## Gateway root");
  if (heading < 0) throw new Error("docs/API.md has no '## Gateway root' section");
  const fence = markdown.indexOf("```json", heading);
  const end = markdown.indexOf("```", fence + 7);
  if (fence < 0 || end < 0) throw new Error("docs/API.md 'Gateway root' has no JSON block");
  return markdown.slice(fence + 7, end);
}

/** `METHOD /path` entries of the documented `GET /` example. */
function documentedIndex(markdown: string): string[] {
  const entries: string[] = [];
  for (const match of documentedIndexBlock(markdown).matchAll(/"((?:GET|POST|DELETE|PUT|PATCH)\s+\/[^"]*)"/g)) {
    const value = match[1];
    if (value !== undefined) entries.push(value.replace(/\s+/g, " ").trim());
  }
  return entries;
}

/** The `endpoints` array of the documented `GET /` example. */
function documentedEndpoints(markdown: string): string[] {
  const parsed = JSON.parse(documentedIndexBlock(markdown)) as { endpoints?: unknown };
  if (!Array.isArray(parsed.endpoints)) {
    throw new Error("docs/API.md 'Gateway root' example has no endpoints array");
  }
  return parsed.endpoints.map((entry) => String(entry).replace(/\s+/g, " ").trim());
}

describe("the GET / endpoint index (docs/API.md)", () => {
  it("parses an index out of the documentation", () => {
    // A broken extraction must not turn the comparison below into a no-op.
    expect(documentedIndex(read("docs/API.md")).length).toBeGreaterThanOrEqual(18);
    expect(documentedEndpoints(read("docs/API.md")).length).toBeGreaterThanOrEqual(18);
  });

  it("lists exactly the routes src/ registers", () => {
    // `GET /` is served by the route itself and is deliberately absent from the
    // body it returns; `test/regressions.test.ts` pins that the live body equals
    // the router table, and the case below pins the documented example against
    // the live body, so the two cannot cancel each other out.
    const routes = registeredRoutes().filter((route) => route !== "GET /");
    expect([...documentedIndex(read("docs/API.md"))].sort()).toEqual(routes);
  });

  it("matches the live GET / response body exactly", async () => {
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      await app.ready();
      const live = (await app.inject({ method: "GET", url: "/" })).json() as { endpoints: string[] };
      expect(documentedEndpoints(read("docs/API.md"))).toEqual(
        live.endpoints.map((entry) => entry.replace(/\s+/g, " ").trim()),
      );
    } finally {
      await app.close();
    }
  });

  it("spells every entry as 'METHOD /path' with one space", () => {
    for (const entry of documentedIndex(read("docs/API.md"))) {
      expect(entry, `the index entry "${entry}" is not canonical`).toMatch(/^[A-Z]+ \/\S*$/);
    }
  });

  it("documents the service name and version the gateway actually reports", async () => {
    // The example block is the machine-readable identity of the deployment, so
    // its `service`/`version` must match both the live body and the compiled-in
    // constants: comparing only `endpoints` let a version bump leave the
    // documented example stale with a green suite.
    const documented = JSON.parse(documentedIndexBlock(read("docs/API.md"))) as {
      service?: unknown;
      version?: unknown;
    };
    const ctx = createTestContext();
    const app = await buildServer(ctx);
    try {
      await app.ready();
      const live = (await app.inject({ method: "GET", url: "/" })).json() as {
        service: string;
        version: string;
      };
      expect(documented.service).toBe(live.service);
      expect(documented.version).toBe(live.version);
      expect(live.service).toBe(SERVICE_NAME);
      expect(live.version).toBe(VERSION);
    } finally {
      await app.close();
    }
  });
});

// ------------------------------------------------------------------- P-15 ---

/**
 * The application metric names declared in `src/metrics/registry.ts`.
 *
 * Every collector is declared as `` `${prefix}<name>` ``, so the literal after
 * the prefix is the name `GET /metrics` exposes under `opencode_api_`.
 */
function metricNames(): string[] {
  const names = new Set<string>();
  const source = read("src/metrics/registry.ts");
  for (const match of source.matchAll(/name:\s*`\$\{prefix\}([a-z0-9_]+)`/g)) {
    const name = match[1];
    if (name !== undefined) names.add(name);
  }
  return [...names].sort();
}

describe("the metric documentation (docs/API.md)", () => {
  it("finds the metric names src/metrics/registry.ts declares", () => {
    // A broken extraction must not turn the check below into a silent no-op.
    expect(metricNames().length).toBeGreaterThanOrEqual(13);
    for (const name of ["http_requests_total", "upstream_request_duration_seconds", "completions_total"]) {
      expect(metricNames(), `${name} was not parsed out of src/metrics/registry.ts`).toContain(name);
    }
  });

  it("mentions every metric series in docs/API.md", () => {
    const documentation = read("docs/API.md");
    const undocumented = metricNames().filter((name) => !documentation.includes(name));
    expect(undocumented).toEqual([]);
  });

  it("mentions every metric series in README.md", () => {
    const readme = read("README.md");
    const undocumented = metricNames().filter((name) => !readme.includes(name));
    expect(undocumented).toEqual([]);
  });
});

describe("the documented fallbacks and error rows (D1-D3)", () => {
  it("names the wire type of the 499 row", () => {
    const row = read("docs/API.md")
      .split(/\r?\n/)
      .find((line) => line.startsWith("| `499`"));
    expect(row, "docs/API.md has no 499 row").toBeDefined();
    expect(row).toContain("`api_error`");
    expect(row).toContain("`timeout_error`");
  });

  it("ships a deny-first OPENCODE_AGENT_PERMISSIONS example", () => {
    const line = read(".env.example")
      .split(/\r?\n/)
      .find((entry) => entry.includes("OPENCODE_AGENT_PERMISSIONS="));
    expect(line, ".env.example has no OPENCODE_AGENT_PERMISSIONS example").toBeDefined();
    expect(line).not.toContain('"effect":"allow"');
    expect(line).toContain('"effect":"deny"');
  });

  it("documents a warning for every unrecognised value class", () => {
    const documentation = read("docs/CONFIGURATION.md");
    for (const pattern of [
      /Boolean values accept[\s\S]{0,400}?warning/,
      /Integer values must be[\s\S]{0,400}?warning/,
      /OPENCODE_REASONING_DEFAULT` and `OPENCODE_LOG_LEVEL`[\s\S]{0,400}?warning/,
    ]) {
      expect(documentation, String(pattern)).toMatch(pattern);
    }
  });
});

describe("the published-default-key exposure is documented as advisory", () => {
  // `src/startup.ts` reports a network-reachable bind that still accepts
  // `sk-dummy-123`, and `src/index.ts` logs it at `error` level — but startup is
  // deliberately never refused, because the container image binds `0.0.0.0` and
  // a fresh `docker run` with no environment has to come up. Documentation that
  // claims otherwise sends an operator to size a crash-loop alert on a condition
  // that never fires.
  it("does not list the built-in key as a fatal startup condition", () => {
    const validation = read("docs/CONFIGURATION.md");
    const start = validation.indexOf("## Startup validation");
    expect(start, "docs/CONFIGURATION.md has no '## Startup validation' section").toBeGreaterThanOrEqual(0);
    const end = validation.indexOf("\n## ", start + 1);
    const section = end < 0 ? validation.slice(start) : validation.slice(start, end);

    // The list must not claim the built-in key stops startup.
    expect(section).not.toMatch(/`sk-dummy-123`[\s\S]{0,300}?(?:must never start|exits with code 1|refuses to start)/);
    // And it must say so explicitly, so the advisory nature is not just implied.
    expect(section).toMatch(/never fatal/i);
  });

  it("keeps the Dockerfile header honest about the requirement", () => {
    const dockerfile = read("Dockerfile");
    // "required" was the old wording; the image boots on the published key.
    expect(dockerfile).not.toMatch(/`OPENCODE_API_KEYS` is required/);
    expect(dockerfile).not.toMatch(/refuses to start while it still accepts/);
    expect(dockerfile).toContain("starts anyway");
  });
});

// ------------------------------------------------------------------- I-19 ---

/** `METHOD /path` rows of the README's `## Endpoints` table. */
function readmeEndpointRows(markdown: string): string[] {
  const start = markdown.indexOf("## Endpoints");
  if (start < 0) throw new Error("README.md has no '## Endpoints' section");
  const end = markdown.indexOf("\n## ", start + 1);
  const section = end < 0 ? markdown.slice(start) : markdown.slice(start, end);
  const rows: string[] = [];
  for (const match of section.matchAll(/^\|\s*`(GET|POST|PUT|DELETE|PATCH)`\s*\|\s*`([^`]+)`\s*\|/gm)) {
    const method = match[1];
    const routePath = match[2];
    if (method !== undefined && routePath !== undefined) rows.push(`${method} ${routePath}`);
  }
  return rows.sort();
}

describe("the README endpoint table lists every route src/ registers", () => {
  it("parses the shipped table", () => {
    expect(readmeEndpointRows(README_TEXT).length).toBeGreaterThanOrEqual(28);
  });

  it("includes the admin drain, usage and turns routes", () => {
    const rows = readmeEndpointRows(README_TEXT);
    for (const route of [
      "POST /admin/drain",
      "POST /admin/resume",
      "GET /admin/usage",
      "GET /admin/turns",
      "DELETE /admin/turns/{turnId}",
    ]) {
      expect(rows, `README.md omits ${route}`).toContain(route);
    }
  });

  it("matches registeredRoutes() exactly", () => {
    expect(readmeEndpointRows(README_TEXT)).toEqual(registeredRoutes());
  });
});

describe("the architecture module index is ordered and the queue bound is configurable", () => {
  it("numbers the §4 module sections in ascending order", () => {
    const architecture = read("docs/ARCHITECTURE.md");
    const headings = [...architecture.matchAll(/^### (4\.\d+) /gm)].map((match) => match[1]);
    expect(headings).toEqual(["4.1", "4.2", "4.3", "4.4", "4.5", "4.6", "4.7"]);
  });

  it("describes the per-turn queue bound as config.queueMaxEvents, not a fixed constant", () => {
    const architecture = read("docs/ARCHITECTURE.md");
    expect(architecture).not.toContain("at most `MAX_QUEUED_EVENTS` (10 000) frames");
    expect(architecture).toContain("config.queueMaxEvents");
    expect(architecture).toContain("OPENCODE_QUEUE_MAX_EVENTS");
  });
});
