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
const KEY_PATTERN = /^([ \t]*OPENCODE_API_KEYS[ \t]*=[ \t]*)(.*)$/m;

const args = new Set(process.argv.slice(2));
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
const match = existing === undefined ? null : KEY_PATTERN.exec(existing);
const currentValue = match?.[2]?.trim() ?? "";

const isDefault = currentValue === "" || currentValue === DEFAULT_API_KEY;
if (existing !== undefined && !isDefault && !force) {
  console.log(`.env already exists at ${envPath} with a custom OPENCODE_API_KEYS value.`);
  console.log("Leaving it untouched. Use `pnpm setup -- --random --force` to replace it.");
  process.exit(0);
}

const key = useRandom ? randomBytes(32).toString("base64url") : DEFAULT_API_KEY;
const template = existing ?? fs.readFileSync(examplePath, "utf8");

// `.env` holds the gateway's only credential, so it is written owner-only
// (0600). `mode` is ignored on Windows, which is expected; the explicit chmod
// covers a file that already existed with wider permissions, since `mode` only
// applies at creation time.
const PRIVATE_MODE = 0o600;

if (!KEY_PATTERN.test(template)) {
  // The file exists but has no OPENCODE_API_KEYS line (empty file, or a .env
  // written by hand): append it rather than failing.
  const separator = template.length === 0 || template.endsWith("\n") ? "" : "\n";
  fs.writeFileSync(envPath, `${template}${separator}OPENCODE_API_KEYS=${key}\n`, { encoding: "utf8", mode: PRIVATE_MODE });
  fs.chmodSync(envPath, PRIVATE_MODE);
  console.log(`Wrote ${envPath} (appended OPENCODE_API_KEYS).`);
} else {
  fs.writeFileSync(envPath, template.replace(KEY_PATTERN, `$1${key}`), { encoding: "utf8", mode: PRIVATE_MODE });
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
