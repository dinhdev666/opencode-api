/**
 * Resolve the floor of the commit range the commit-message gate lints.
 *
 * `.github/workflows/ci.yml` lints the commits an event introduced, but the
 * revision the event names is only a *candidate* floor. `github.event.before` is
 * all zeros for the first push of a branch, and a tag push names the tag object
 * it replaced — an object a `fetch-depth: 0` clone never fetches, which is what
 * a force-moved release tag looks like. Even a revision the clone does have can
 * introduce nothing: a tag re-created on the commit `main` already carries, or a
 * pull request whose base advanced past its head.
 *
 * The fallback used to be `git merge-base origin/main <head>`, which answers
 * `<head>` itself in exactly that last case. `commitlint --from X --to X` is a
 * usage error — `Invalid input flags: --from and --to point to the same commit`,
 * exit 9 — not a lint verdict, so the `commit-messages` job went red on the push
 * with the least to check: the `v1.0.0` tag moved onto a commit `main` already
 * carried. This script answers a floor that always forms a real range, in this
 * order:
 *
 *   1. `<base>` when this clone has it as a commit and `git rev-list --count
 *      <base>..<head>` is not zero — the range the event itself describes;
 *   2. the merge base of `<head>` and a candidate branch (`origin/main`, then
 *      `main`) when the range from it is not empty — the commits the branch
 *      adds to `main`, which is what the first push of a branch should lint;
 *   3. `<head>`'s first parent, so the commits the pushed revision adds to what
 *      it sits on are linted — the revision itself and, for a merge commit, the
 *      commits it merges in — when neither applies;
 *   4. nothing at all for a root commit, which has no parent to offer — the
 *      caller then lints that one revision with `commitlint --last`.
 *
 * Usage: node scripts/lint-commit-base.mjs <base> <head> [<candidate> ...]
 *
 * `<base>` may be empty, all zeros, or a revision this clone does not have; it
 * is a hint, never a promise. The resolved revision is the only thing written to
 * stdout, so a caller can substitute it directly, and an empty stdout means no
 * floor is usable. Exit code 2 is a usage error, which includes a `<head>` that
 * is not a commit here.
 */
import { execFileSync } from "node:child_process";

/** Run `git` in the working directory, with stdout captured and no shell. */
function git(args) {
  return execFileSync("git", args, {
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  }).trim();
}

/** The full SHA `revision` names as a commit, or `""` when this clone has no such commit. */
function commitOf(revision) {
  if (revision === "") return "";
  try {
    return git(["rev-parse", "--verify", "--quiet", `${revision}^{commit}`]);
  } catch {
    return "";
  }
}

/** How many commits `head` carries that `base` does not; zero is not a range. */
function addedBy(base, head) {
  try {
    return Number(git(["rev-list", "--count", `${base}..${head}`]));
  } catch {
    return 0;
  }
}

/** The newest commit `candidate` and `head` share, or `""` when they share none. */
function commonAncestor(candidate, head) {
  const commit = commitOf(candidate);
  if (commit === "") return "";
  try {
    return git(["merge-base", commit, head]);
  } catch {
    return "";
  }
}

const [baseArg = "", headArg, ...candidateArgs] = process.argv.slice(2);

if (headArg === undefined) {
  console.error("usage: node scripts/lint-commit-base.mjs <base> <head> [<candidate> ...]");
  process.exit(2);
}

const head = commitOf(headArg);
if (head === "") {
  console.error(`lint-commit-base: ${headArg} is not a commit in this repository`);
  process.exit(2);
}

const candidates = candidateArgs.length > 0 ? candidateArgs : ["origin/main", "main"];
// Every candidate is tried, not just the first that exists: a branch whose merge
// base with `main` is the pushed revision itself says nothing, while a later
// candidate may still hold the branch point.
const floors = [
  commitOf(baseArg),
  ...candidates.map((candidate) => commonAncestor(candidate, head)),
];

for (const floor of floors) {
  if (floor !== "" && addedBy(floor, head) > 0) {
    process.stdout.write(`${floor}\n`);
    process.exit(0);
  }
}

// The pushed revision's own range. A merge commit's first parent is the branch
// it was merged into, so this lints the merge and the commits it brought along;
// a root commit has no parent, and the caller lints it with `commitlint --last`.
const parent = commitOf(`${head}^`);
if (parent !== "") {
  process.stdout.write(`${parent}\n`);
  process.exit(0);
}

console.error(`lint-commit-base: ${head} is a root commit; there is no base to lint from.`);