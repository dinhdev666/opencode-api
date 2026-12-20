#!/usr/bin/env node
/**
 * Create or repair `.env` for opencode-api.
 *
 * - Copies `.env.example` to `.env` when `.env` is missing.
 * - By default keeps the built-in development key `sk-dummy-123`, which the
 *   gateway also uses when no key is configured at all.
 * - With `--random`, replaces `OPENCODE_API_KEYS` with a freshly generated
 *   32-byte secret instead.
 * - Never silently overwrites a key you already configured: pass `--force` to
 *   replace an existing non-default key.
 *
 * "Already configured" is decided by parsing the file the way the gateway does
 * (`dotenv.parse`, so duplicate keys resolve last-wins) and looking at both
 * accepted spellings, `OPENCODE_API_KEYS` and its `OPENCODE_API_KEY` alias. A
 * non-default value in either spelling blocks a rewrite unless `--force` is
 * passed - otherwise a key written as `export OPENCODE_API_KEYS=…`,
 * `OPENCODE_API_KEYS: …` or `OPENCODE_API_KEY=…` used to be invisible here and
 * the script appended `OPENCODE_API_KEYS=sk-dummy-123`, either silently
 * replacing the operator's secret (last-wins) or publishing the default key
 * alongside it.
 *
 * When a rewrite is allowed, *every* line that assigns either spelling is
 * replaced in place, so no stale value survives and no duplicate is appended.
 * A single `OPENCODE_API_KEYS=` line is only appended when the file assigns
 * neither variable at all. The file is written owner-only (0600).
 *
 * Usage:
 *   pnpm setup
 *   pnpm setup -- --random
 *   pnpm setup -- --random --force
 */
import { randomBytes } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const DEFAULT_API_KEY = "sk-dummy-123";
/** Both accepted spellings; `OPENCODE_API_KEYS` is the documented one. */
const KEY_NAMES = ["OPENCODE_API_KEYS", "OPENCODE_API_KEY"];
/**
 * A line that assigns either spelling, captured as `[full, prefix, value]`.
 *
 * Mirrors the subset of `dotenv`'s grammar the gateway reads: optional
 * indentation, an optional `export `, the key name, then either `=` (with
 * optional padding) or `:` followed by whitespace. A `:` with no space after it
 * is not a separator for `dotenv`, so it is not one here either.
 */
const KEY_LINE_PATTERN = /^([ \t]*(?:export[ \t]+)?OPENCODE_API_KEYS?[ \t]*(?:=[ \t]*|:[ \t]+))(.*)$/gm;

/**
 * Parse `.env` exactly as the gateway does.
 *
 * `dotenv` is a runtime dependency of the gateway, so the import succeeds in a
 * normal checkout. It is resolved dynamically because a copy of this script can
 * be run on its own (the SEC-15 regression copies it into a temporary directory
 * that has no `node_modules`); the fallback reproduces `dotenv`'s grammar so
 * both paths agree.
 *
 * @param {string} content
 * @returns {Promise<Record<string, string>>}
 */
async function parseEnvFile(content) {
  try {
    const { parse } = await import("dotenv");
    return parse(content);
  } catch {
    return fallbackParseEnv(content);
  }
}

/**
 * `dotenv`'s parser (v17), inlined for the standalone-copy case only.
 *
 * @param {string} source
 * @returns {Record<string, string>}
 */
function fallbackParseEnv(source) {
  const parsed = {};
  const line = /(?:^|^)\s*(?:export\s+)?([\w.-]+)(?:\s*=\s*?|:\s+?)(\s*'(?:\\'|[^'])*'|\s*"(?:\\"|[^"])*"|\s*`(?:\\`|[^`])*`|[^#\r\n]+)?\s*(?:#.*)?(?:$|$)/gm;
  const lines = source.toString().replace(/\r\n?/gm, "\n");
  let match;
  while ((match = line.exec(lines)) !== null) {
    const key = match[1];
    let value = match[2] || "";
    value = value.trim();
    const maybeQuote = value[0];
    value = value.replace(/^(['"`])([\s\S]*)\1$/gm, "$2");
    if (maybeQuote === '"') {
      value = value.replace(/\\n/g, "\n").replace(/\\r/g, "\r");
    }
    parsed[key] = value;
  }
  return parsed;
}

const knownArgs = new Set(["--random", "--force"]);
const rawArgs = process.argv.slice(2);
const unknownArgs = rawArgs.filter((arg) => !knownArgs.has(arg));
if (unknownArgs.length > 0) {
  console.error(`Unknown option(s): ${unknownArgs.join(", ")}`);
  console.error("Usage: pnpm setup -- [--random] [--force]");
  process.exit(2);
}
const args = new Set(rawArgs);
const useRandom = args.has("--random");
const force = args.has("--force");

const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const envPath = path.join(projectRoot, ".env");
const examplePath = path.join(projectRoot, ".env.example");

if (!fs.existsSync(examplePath)) {
  console.error(`Cannot find ${examplePath}. Run this script from the project directory.`);
  process.exit(1);
}

const existing = fs.existsSync(envPath) ? fs.readFileSync(envPath, "utf8") : undefined;
const parsed = existing === undefined ? {} : await parseEnvFile(existing);
/** Spellings that currently carry a non-empty value. */
const configuredNames = KEY_NAMES.filter((name) => (parsed[name] ?? "").trim() !== "");
const isDefault = configuredNames.every((name) => (parsed[name] ?? "").trim() === DEFAULT_API_KEY);
if (existing !== undefined && !isDefault && !force) {
  console.log(`.env already exists at ${envPath} with a custom ${configuredNames.join(" / ")} value.`);
  console.log("Leaving it untouched. Use `pnpm setup -- --random --force` to replace it.");
  process.exit(0);
}
if (existing !== undefined && !isDefault && force && !useRandom) {
  console.error(
    `.env already exists at ${envPath} with a custom ${configuredNames.join(" / ")} value; ` +
      "refusing to downgrade it to the published default key.",
  );
  console.error("Use `pnpm setup -- --random --force` to rotate it to a strong random key.");
  process.exit(2);
}

const key = useRandom ? randomBytes(32).toString("base64url") : DEFAULT_API_KEY;
const template = existing ?? fs.readFileSync(examplePath, "utf8");

// `.env` holds the gateway's only credential, so it is written owner-only
// (0600). `mode` is ignored on Windows, which is expected; the explicit chmod
// covers a file that already existed with wider permissions, since `mode` only
// applies at creation time.
const PRIVATE_MODE = 0o600;

if (template.match(KEY_LINE_PATTERN) === null) {
  // The file exists but assigns neither spelling (empty file, or a .env written
  // by hand): append one canonical line rather than failing.
  const separator = template.length === 0 || template.endsWith("\n") ? "" : "\n";
  fs.writeFileSync(envPath, `${template}${separator}OPENCODE_API_KEYS=${key}\n`, { encoding: "utf8", mode: PRIVATE_MODE });
  fs.chmodSync(envPath, PRIVATE_MODE);
  console.log(`Wrote ${envPath} (appended OPENCODE_API_KEYS).`);
} else {
  // Replace the value on every matching line (both spellings, `export` prefix
  // and both separators) instead of appending a duplicate.
  const rewritten = template.replace(KEY_LINE_PATTERN, (_line, prefix) => `${prefix}${key}`);
  fs.writeFileSync(envPath, rewritten, { encoding: "utf8", mode: PRIVATE_MODE });
  fs.chmodSync(envPath, PRIVATE_MODE);
  console.log(`Wrote ${envPath}`);
}
console.log("");
console.log(`API key: ${key}`);
if (!useRandom) {
  console.log("That is the built-in development key — fine on localhost, replace it before exposing the port.");
  console.log("For a strong random key instead:  pnpm setup -- --random --force");
}
console.log("");
console.log("Start the gateway with:  pnpm dev      (or: pnpm build && pnpm start)");
console.log(`Then call it with:       Authorization: Bearer ${key}`);
