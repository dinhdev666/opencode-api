/**
 * The commit-message gate must never hand `commitlint` a range that is not one.
 *
 * The `CI` run on the `v1.0.0` tag failed with `Invalid input flags: --from and
 * --to point to the same commit` (exit 9) — a usage error, not a lint verdict.
 * The tag had been moved onto a commit `main` already carried, so
 * `github.event.before` named the tag object it replaced, which a
 * `fetch-depth: 0` clone never fetches, and the fallback
 * `git merge-base origin/main <head>` answered `<head>` itself.
 *
 * `scripts/lint-commit-base.mjs` owns that decision now. These cases drive it in
 * scratch repositories shaped like the events that reach the fallback — the
 * first push of a branch, a tag re-created on `main`'s own commit, a pull
 * request whose base moved past its head, and a root commit — and the
 * assertions are about the range the gate would lint (the floor is never the
 * head, and the range is never empty), not about the resolver's formatting.
 *
 * They are real `git` in a temporary directory: no network, no gateway, no
 * OpenCode CLI.
 */
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { readRepoFile as read, repoRoot } from "./helpers/source-inventory.js";

const resolver = path.join(repoRoot, "scripts/lint-commit-base.mjs");
const rangeLinter = path.join(repoRoot, "scripts/lint-commit-range.mjs");
const absentRevision = "fcb84df511821ae1ca7562147a8bdd16d96a142d";
const zeroRevision = "0000000000000000000000000000000000000000";

const scratchRoots: string[] = [];

afterEach(() => {
  for (const root of scratchRoots.splice(0)) rmSync(root, { recursive: true, force: true });
});

/** `git` in `cwd`, with an identity of its own so no global config is needed. */
function git(cwd: string, ...args: string[]): string {
  return execFileSync(
    "git",
    ["-c", "user.name=CI Guard", "-c", "user.email=guard@example.com", ...args],
    { cwd, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] },
  ).trim();
}

/** An empty repository whose default branch is `main`, removed after the test. */
function scratchRepo(): string {
  const root = mkdtempSync(path.join(tmpdir(), "lint-commit-base-"));
  scratchRoots.push(root);
  git(root, "init", "--quiet", "-b", "main");
  return root;
}

/** One commit whose message is `subject`; returns its full SHA. */
function commit(cwd: string, subject: string): string {
  writeFileSync(path.join(cwd, "history.txt"), `${subject}\n`, { flag: "a" });
  git(cwd, "add", "history.txt");
  git(cwd, "commit", "--quiet", "--message", subject);
  return git(cwd, "rev-parse", "HEAD");
}

/** Run the resolver in `cwd` and capture its verdict. */
function resolve(cwd: string, ...args: string[]): { status: number; stdout: string; stderr: string } {
  try {
    const stdout = execFileSync("node", [resolver, ...args], {
      cwd,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    });
    return { status: 0, stdout: stdout.trim(), stderr: "" };
  } catch (error) {
    const failure = error as { status?: number; stdout?: string; stderr?: string };
    return { status: failure.status ?? 1, stdout: (failure.stdout ?? "").trim(), stderr: failure.stderr ?? "" };
  }
}

/** The commits `base..head` holds — exactly what `commitlint --from base --to head` reads. */
function revisionCount(cwd: string, base: string, head: string): number {
  return Number(git(cwd, "rev-list", "--count", `${base}..${head}`));
}

/**
 * The contract, asserted wherever the resolver answers: an empty stdout is the
 * documented "lint the pushed revision with `--last`", and any revision it does
 * answer has to be one `commitlint` accepts as a range floor.
 */
function expectUsableFloor(result: { status: number; stdout: string; stderr: string }, cwd: string, head: string): void {
  expect(result.status, result.stderr).toBe(0);
  if (result.stdout === "") return;
  expect(result.stdout, "`commitlint --from X --to X` is a usage error").not.toBe(head);
  expect(revisionCount(cwd, result.stdout, head)).toBeGreaterThan(0);
}

describe("the range floor never makes an empty range", () => {
  it("falls back to the pushed revision when the tag's previous value was never fetched", () => {
    const repo = scratchRepo();
    const first = commit(repo, "feat(history): write the first commit");
    const head = commit(repo, "chore(release): merge the shared-guard refactor");

    // The failing event: `before` was the tag object the force-moved `v1.0.0`
    // replaced, so the clone has no such commit and the branch merge base is
    // `main`'s tip — the pushed revision itself.
    const result = resolve(repo, absentRevision, head);

    expectUsableFloor(result, repo, head);
    expect(result.stdout).toBe(first);
    expect(revisionCount(repo, first, head)).toBe(1);
  });

  it("lints what a merge adds when the tag lands on a merge commit", () => {
    const repo = scratchRepo();
    const trunk = commit(repo, "feat(history): write the first commit");
    git(repo, "checkout", "--quiet", "-b", "refactor/shared-guards");
    commit(repo, "refactor: share the duplicated guards and drop dead exports");
    git(repo, "checkout", "--quiet", "main");
    git(
      repo,
      "merge",
      "--quiet",
      "--no-ff",
      "--message",
      "chore(release): merge the shared-guard refactor",
      "refactor/shared-guards",
    );
    const merge = git(repo, "rev-parse", "HEAD");

    // The exact shape of the failing event: `v1.0.0` pointed at this merge, so
    // `main` — and with it the merge base — was the merge itself. Its first
    // parent is the floor, which lints the merge and the commit it brought in.
    const result = resolve(repo, absentRevision, merge);

    expectUsableFloor(result, repo, merge);
    expect(result.stdout).toBe(trunk);
    expect(revisionCount(repo, trunk, merge)).toBe(2);
  });

  it("keeps the range a first push adds to main", () => {
    const repo = scratchRepo();
    const base = commit(repo, "feat(history): write the first commit");
    git(repo, "checkout", "--quiet", "-b", "feat/the-second-commit");
    const head = commit(repo, "fix(sessions): release the slot after a timeout");

    // A branch's first push carries no `before` at all, only zeros.
    const result = resolve(repo, zeroRevision, head);

    expectUsableFloor(result, repo, head);
    expect(result.stdout).toBe(base);
  });

  it("keeps the base an ordinary push names", () => {
    const repo = scratchRepo();
    const base = commit(repo, "feat(history): write the first commit");
    const head = commit(repo, "fix(sessions): release the slot after a timeout");

    const result = resolve(repo, base, head);

    expectUsableFloor(result, repo, head);
    expect(result.stdout).toBe(base);
    expect(revisionCount(repo, base, head)).toBe(1);
  });

  it("answers nothing rather than a base that moved past the head", () => {
    const repo = scratchRepo();
    const head = commit(repo, "feat(history): write the first commit");
    const base = commit(repo, "fix(sessions): a later commit on main");

    // An out-of-date pull request: `base..head` is empty because the head is an
    // ancestor of the base, which is the other way the gate used to receive
    // `--from X --to Y` for a range with nothing in it.
    const result = resolve(repo, base, head);

    expectUsableFloor(result, repo, head);
    expect(result.stdout).toBe("");
  });

  it("answers nothing for a root commit, so the caller lints that revision alone", () => {
    const repo = scratchRepo();
    const root = commit(repo, "feat(history): write the first commit");

    // The only revision a push can name, and it has no parent to serve as a floor.
    const result = resolve(repo, zeroRevision, root);

    expectUsableFloor(result, repo, root);
    expect(result.stdout).toBe("");
  });

  it("refuses a head that is not a commit instead of resolving nonsense", () => {
    const repo = scratchRepo();
    commit(repo, "feat(history): write the first commit");

    const result = resolve(repo, zeroRevision, absentRevision);

    expect(result.status).toBe(2);
    expect(result.stderr).toContain("is not a commit");
  });
});

describe("the commit-messages job resolves the floor through the script", () => {
  const workflow = read(".github/workflows/ci.yml");
  const stepStart = workflow.indexOf("- name: Lint the commit messages");
  const stepEnd = workflow.indexOf("- name: Lint the commits pushed to main");
  const step = workflow.slice(stepStart, stepEnd);

  it("finds the step it is guarding", () => {
    expect(stepStart).toBeGreaterThan(0);
    expect(stepEnd).toBeGreaterThan(stepStart);
  });

  it("hands commitlint only a resolved floor", () => {
    expect(step).toContain('node scripts/lint-commit-base.mjs "$from" "$to"');
    expect(step).toContain('--from "$base" --to "$to"');
    // The failing fallback is gone: the merge base is no longer computed inline,
    // where nothing could assert what it answers.
    expect(step).not.toContain("git merge-base");
    expect(step).not.toContain('commitlint --from "$from"');
  });

  it("lints one revision, not the whole history, when no floor is left", () => {
    expect(step).toContain("pnpm exec commitlint --last --verbose");
    expect(step).not.toMatch(/commitlint --to /);
  });
});

/** Run the range/head linter in a scratch repository and capture its verdict. */
function lintRange(cwd: string, ...args: string[]): { status: number; output: string } {
  try {
    const output = execFileSync("node", [rangeLinter, ...args], {
      cwd,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    });
    return { status: 0, output };
  } catch (error) {
    const failure = error as { status?: number; stdout?: string; stderr?: string };
    return { status: failure.status ?? 1, output: `${failure.stdout ?? ""}${failure.stderr ?? ""}` };
  }
}

describe("the local head mode lints raw messages with default ignores disabled", () => {
  it("lints a root commit when it is named directly", () => {
    const repo = scratchRepo();
    const root = commit(repo, "feat(sessions): write the first commit");

    const result = lintRange(repo, "--head", root);

    expect(result.status, result.output).toBe(0);
    expect(result.output).toContain("feat(sessions): write the first commit");
  });

  it("rejects an invalid root commit message", () => {
    const repo = scratchRepo();
    const root = commit(repo, "update stuff");

    const result = lintRange(repo, "--head", root);

    expect(result.status, result.output).toBe(1);
    expect(result.output).toContain("type-empty");
  });

  it("rejects the default merge subject git writes, as CI does", () => {
    const repo = scratchRepo();
    commit(repo, "feat(history): write the first commit");
    git(repo, "checkout", "--quiet", "-b", "feature/raw-head");
    commit(repo, "fix(sessions): release the slot after a timeout");
    git(repo, "checkout", "--quiet", "main");
    git(repo, "merge", "--quiet", "--no-ff", "--message", "Merge branch 'feature/raw-head'", "feature/raw-head");

    const result = lintRange(repo, "--head", "HEAD");

    expect(result.status, result.output).toBe(1);
    expect(result.output).toContain("Merge branch 'feature/raw-head'");
    expect(result.output).toContain("subject-empty");
  });

  it("accepts a conventional merge subject through the same mode", () => {
    const repo = scratchRepo();
    commit(repo, "feat(history): write the first commit");
    git(repo, "checkout", "--quiet", "-b", "feature/raw-head");
    commit(repo, "fix(sessions): release the slot after a timeout");
    git(repo, "checkout", "--quiet", "main");
    git(
      repo,
      "merge",
      "--quiet",
      "--no-ff",
      "--message",
      "chore(release): merge the raw head guard",
      "feature/raw-head",
    );

    const result = lintRange(repo, "--head", "HEAD");

    expect(result.status, result.output).toBe(0);
    expect(result.output).toContain("chore(release): merge the raw head guard");
  });

  it("is what pnpm lint:commits runs", () => {
    const manifest = JSON.parse(read("package.json")) as { scripts?: Record<string, string> };
    expect(manifest.scripts?.["lint:commits"]).toBe("node scripts/lint-commit-range.mjs --head HEAD");
    expect(manifest.scripts?.["lint:commits"]).not.toContain("commitlint --last");
  });
});

describe("the main-push gate handles a root commit through the range scripts", () => {
  const workflow = read(".github/workflows/ci.yml");
  const start = workflow.indexOf("- name: Lint the commits pushed to main, merges included");
  const end = workflow.indexOf("- name: Lint the pull request title");
  const mainStep = workflow.slice(start, end);

  it("finds the main-only step", () => {
    expect(start).toBeGreaterThan(0);
    expect(end).toBeGreaterThan(start);
  });

  it("resolves the floor through lint-commit-base instead of appending ^", () => {
    expect(mainStep).toContain('node scripts/lint-commit-base.mjs "${PUSH_BEFORE_SHA:-}" "$PUSH_HEAD_SHA"');
    expect(mainStep).not.toContain('"$PUSH_HEAD_SHA^"');
  });

  it("falls back to linting the head commit's raw message when no floor exists", () => {
    expect(mainStep).toContain('pnpm lint:commits:range --head "$PUSH_HEAD_SHA"');
    expect(mainStep).toContain('pnpm lint:commits:range "$base" "$PUSH_HEAD_SHA"');
  });
});
