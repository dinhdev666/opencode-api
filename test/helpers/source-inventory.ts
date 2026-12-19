/**
 * Source-file fixtures shared by the CI and documentation guards.
 *
 * Those tests assert on the shipped files as text, so they need the same
 * repository root and route inventory. Keeping one scanner here prevents two
 * guards from disagreeing about which files or route spellings they cover.
 */
import { readFileSync, readdirSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");

/** Read one repository file as UTF-8 text. */
export function readRepoFile(relativePath: string): string {
  return readFileSync(path.join(repoRoot, relativePath), "utf8");
}

/** Every `.ts` file below `src/`, relative to the repository root. */
function sourceFiles(): string[] {
  const files: string[] = [];
  const walk = (directory: string): void => {
    for (const entry of readdirSync(path.join(repoRoot, directory), { withFileTypes: true })) {
      const relative = `${directory}/${entry.name}`;
      if (entry.isDirectory()) walk(relative);
      else if (entry.name.endsWith(".ts")) files.push(relative);
    }
  };
  walk("src");
  return files;
}

/**
 * Every route `src/` registers, as canonical `METHOD /path` strings.
 *
 * Both Fastify registration spellings are covered: the literal call with an
 * optional generic parameter, and the object form of `app.route()`.
 */
export function registeredRoutes(): string[] {
  const routes = new Set<string>();
  const direct = /\bapp\.(get|post|delete|put|patch)(?:<[^>]*>)?\(\s*"([^"]+)"/g;
  const object = /\bapp\.route\(\s*\{[^}]*?\bmethod:\s*"([A-Za-z]+)"[^}]*?\burl:\s*"([^"]+)"/gs;
  const canonical = (method: string, routePath: string): string =>
    `${method.toUpperCase()} ${routePath.replace(/:([A-Za-z0-9_]+)/g, "{$1}")}`;

  for (const file of sourceFiles()) {
    const source = readRepoFile(file);
    for (const match of source.matchAll(direct)) {
      const method = match[1];
      const routePath = match[2];
      if (method !== undefined && routePath !== undefined) routes.add(canonical(method, routePath));
    }
    for (const match of source.matchAll(object)) {
      const method = match[1];
      const routePath = match[2];
      if (method !== undefined && routePath !== undefined) routes.add(canonical(method, routePath));
    }
  }
  return [...routes].sort();
}
