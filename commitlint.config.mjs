/**
 * Commit message rules. The authoritative description lives in
 * `CONTRIBUTING.md` → "Commit messages"; this file is the machine-readable
 * copy enforced locally through `pnpm lint:commits` and in CI through
 * `.github/workflows/ci.yml`.
 */
export default {
  extends: ["@commitlint/config-conventional"],
  rules: {
    "type-enum": [
      2,
      "always",
      ["feat", "fix", "perf", "refactor", "docs", "test", "build", "ci", "chore", "revert"],
    ],
    "scope-enum": [
      2,
      "always",
      [
        "openai",
        "anthropic",
        "responses",
        "models",
        "streaming",
        "media",
        "reasoning",
        "tools",
        "upstream",
        "sessions",
        "events",
        "auth",
        "config",
        "server",
        "metrics",
        "docs",
        "deps",
        "release",
      ],
    ],
    // `CONTRIBUTING.md`: header at most 72 characters, body wrapped at 72.
    "header-max-length": [2, "always", 72],
    "body-max-line-length": [2, "always", 72],
    // `CONTRIBUTING.md`: recommend a scope; only a truly repository-wide
    // change may omit it, so a missing scope is a warning, never a failure.
    "scope-empty": [1, "never"],
    "subject-empty": [2, "never"],
    "subject-full-stop": [2, "never", "."],
    "body-leading-blank": [2, "always"],
    "footer-leading-blank": [2, "always"],
  },
};
