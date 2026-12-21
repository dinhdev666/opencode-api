/**
 * Lint the commit messages of a revision range, including merges.
 *
 * `commitlint`'s built-in default ignores silently exempt `Merge branch …`,
 * `Merge pull request …`, `Revert …` and other non-conventional subjects, which
 * is deliberate for third-party history but means the commit this repository
 * creates itself on `main` — the merge commit — was never checked by anything.
 * `main` is also excluded from the `push` trigger, so no workflow ran on it at
 * all. This script closes both gaps: it reads the raw message of every commit in
 * the range through `git cat-file` (byte-exact, no editor or shell rewriting) and
 * lints each one against `commitlint.config.mjs`, with the ignore list disabled
 * so nothing is skipped.
 *
 * Usage: node scripts/lint-commit-range.mjs <from> <to> | --head <revision>
 *        node scripts/lint-commit-range.mjs --message-file <path>
 *        node scripts/lint-commit-range.mjs --message "<subject>"
 *
 * `--message` exists so the guard can be tested against known-bad subjects
 * without creating a commit; `--head` lints one existing commit's raw message,
 * which is what `pnpm lint:commits` uses for the local HEAD and what the
 * main-push gate uses when a root commit has no parent to serve as a floor.
 * CI uses the two-revision form.
 */
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import load from "@commitlint/load";
import lint from "@commitlint/lint";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

async function loadConfig() {
  // The range's commits are this repository's own, so every one of them has to
  // satisfy the convention; `lintOne()` passes `defaultIgnores: false`.
  // `cwd` belongs in load's options argument: passing it in the seed object
  // silently found no config when the script ran outside the repository root.
  return await load({}, { cwd: repoRoot });
}

/**
 * Raw commit message for one revision, exactly as git stores it.
 *
 * `git cat-file commit` prints the object headers, a blank line, then the
 * message; the header count varies (a merge has two `parent` lines), so the
 * message is everything after the *first* blank line rather than a fixed slice.
 */
function messageOf(revision) {
  const raw = execFileSync("git", ["cat-file", "commit", revision], { cwd: process.cwd(), encoding: "utf8" });
  const separator = raw.indexOf("\n\n");
  if (separator < 0) return `${raw}\n`;
  const message = raw.slice(separator + 2);
  return message.endsWith("\n") ? message : `${message}\n`;
}

function revisionsInRange(from, to) {
  const output = execFileSync("git", ["rev-list", `${from}..${to}`], { cwd: process.cwd(), encoding: "utf8" });
  return output.split("\n").map((line) => line.trim()).filter((line) => line !== "");
}

async function lintOne(config, revision, message) {
  const result = await lint(message, config.rules, {
    defaultIgnores: false,
    parserOpts: config.parserPreset?.parserOpts,
    plugins: config.plugins,
  });
  return { revision, message, result };
}

function subjectOf(message) {
  return message.split("\n")[0] ?? "";
}

async function main() {
  const [first, second] = process.argv.slice(2);
  if (first === undefined) {
    console.error(
      "usage: node scripts/lint-commit-range.mjs <from> <to> | --head <revision> | --message \"<subject>\" | --message-file <path>",
    );
    process.exit(2);
  }

  const config = await loadConfig();
  let targets;
  if (first === "--message") {
    targets = [{ revision: null, message: `${second ?? ""}\n` }];
  } else if (first === "--message-file") {
    targets = [{ revision: null, message: readFileSync(String(second), "utf8") }];
  } else if (first === "--head") {
    if (second === undefined) {
      console.error("lint-commit-range: --head needs a revision");
      process.exit(2);
    }
    targets = [{ revision: second, message: messageOf(second) }];
  } else {
    const revisions = revisionsInRange(first, String(second));
    if (revisions.length === 0) {
      console.log(`No commits in ${first}..${second}; nothing to lint.`);
      return;
    }
    targets = revisions.map((revision) => ({ revision, message: messageOf(revision) }));
  }

  let failures = 0;
  for (const target of targets) {
    const { result } = await lintOne(config, target.revision, target.message);
    const guessed = target.revision === null ? "" : ` ${target.revision.slice(0, 7)}`;
    const errors = result.errors.filter((problem) => problem.level === 2);
    const warnings = result.warnings ?? [];
    if (errors.length > 0 || !result.valid) {
      failures += 1;
      console.error(`✖ ${subjectOf(target.message)}${guessed}`);
      for (const problem of errors) console.error(`    ${problem.message} [${problem.name}]`);
    } else {
      const suffix = warnings.length > 0 ? ` (${warnings.length} warning(s))` : "";
      console.log(`✔ ${subjectOf(target.message)}${guessed}${suffix}`);
    }
  }

  if (failures > 0) {
    console.error(`\n✖ ${failures} commit message(s) do not follow CONTRIBUTING.md.`);
    process.exit(1);
  }
  console.log(`\n✔ all ${targets.length} commit message(s) follow CONTRIBUTING.md.`);
}

await main();
