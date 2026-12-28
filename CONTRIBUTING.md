# Contributing to OpenCode API

Thanks for taking the time to contribute. This document covers the development
workflow, the coding standards and — most importantly — the commit message
convention this repository enforces.

## Getting set up

```bash
cargo build --release
./target/release/opencode-api setup   # writes .env; the default API key is sk-dummy-123
./target/release/opencode-api         # http://127.0.0.1:20123
```

For a quick development loop use `cargo run` (unoptimised) or `cargo run --
setup --random`.

Requirements: Rust 1.85 or newer with Cargo (the manifest declares
`rust-version = "1.85"`; CI checks that toolchain on Ubuntu and current stable on
Linux and Windows) and an installed OpenCode CLI 2.x (`opencode --version`). No
Node.js runtime, pnpm, or Node package manager is needed to build, test or run
the gateway. The gateway spawns its own `opencode serve` process, so you do not
need to start anything else.

Run the same checks CI would run before opening a pull request:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test                          # green on a fresh clone; the release smoke test is ignored by default
cargo build --release
cargo test --test smoke_release -- --ignored   # boots target/release/opencode-api, probes /health, requires clean SIGTERM exit
cargo audit                         # RustSec advisories against Cargo.lock (cargo install cargo-audit --version 0.23.0 --locked)
cargo run --quiet --bin lint-commits -- --head HEAD
cargo run --quiet --bin lint-commits -- main HEAD   # every commit in a range, merges included
```

`cargo test` is Node-free: unit/component tests drive the Rust modules and the
real HTTP pipeline, process tests use the scripted fake CLI, and
`tests/golden_fixtures.rs` replays the committed Node-oracle fixtures against
the Rust binary. Tests need no network access and no live OpenCode CLI.

Every push runs the workflow in GitHub Actions (`.github/workflows/ci.yml`), and
every pull request into `main` runs it too. A push to `main` runs only the
`commit-messages` job, because the pull request that produced the merge already
ran the rest of the matrix. The `verify` matrix runs formatting, clippy, the test
suite, the release build and the release smoke on Linux and Windows; `msrv`,
`audit` and `docker` are additive jobs.

The `commit-messages` job lints every commit the event introduced — a pull
request's `base..head`, a push's added commits, or everything a direct push to
`main` added — plus the pull request title, with the `lint-commits` binary
(`src/bin/lint-commits.rs`). It enforces the rules below and has no
default-ignore exemptions.

The revision GitHub reports for an event is only a hint, because it does not
always form a range: `github.event.before` is all zeros for the first push of a
branch, names the tag object it replaced for a tag push (an object the
`fetch-depth: 0` clone never fetched), and can even be a revision that
introduces nothing at all — a release tag re-created on the commit `main`
already carries, or a pull request whose base moved past its head.
`lint-commits --pushed <base> <head>` resolves the floor the same way the old
range scripts did: the event's own base when it forms a real range, otherwise
the merge base with `origin/main`/`main`, otherwise the pushed revision's first
parent; a root commit is linted alone. CI calls exactly this mode.

Commitlint's built-in defaults silently exempt `Merge branch …`,
`Merge pull request …` and `Revert …`; the Rust gate deliberately does not.
**Every** commit in the range, merge commits included, has to satisfy the
convention. Write merge commit messages in the same convention as every other
commit (for example `chore(release): merge the eighth audit pass`): git's
default `Merge branch '…'` subject is rejected. To lint one raw subject:

```bash
cargo run --quiet --bin lint-commits -- --message "feat(server): add a route"
```

## Ground rules

* **English only.** Code, comments, doc comments, log and error messages, tests,
  commit messages, issues and pull requests are written in English.
* **The internal contract is frozen.** `docs/ARCHITECTURE.md` defines the module
  boundaries and contracts. Changing one requires updating every call site and
  the document in the same commit.
* **Streaming is a first-class path.** Every surface must work both streamed and
  buffered; a change that only handles one of them is incomplete.
* **No direct upstream access.** Talk to OpenCode through `ctx.client`
  (`OpencodeClient`) and, for completions, through `ctx.completion`. Never call
  the upstream client or HTTP stack from an adapter, and never call a model
  provider directly. `tests/golden_fixtures.rs` contains a static architecture
  guard that enforces this.
* **Never log secrets.** API keys, upstream passwords and raw `Authorization`
  headers must not reach the logs. Use the redaction already configured in
  `src/logger.rs`.
* **No new runtime dependency without justification.** Keep the dependency set
  small; every addition needs a reason in the manifest/PR and a clean
  `cargo audit`.

## Coding standards

* Rust 2021, formatted with `cargo fmt` (no manual formatting debates).
* `cargo clippy --all-targets -- -D warnings` must stay clean.
* Keep adapter-specific wire formatting inside `src/adapter/<surface>/`; shared
  logic belongs in `src/adapter/common/`.
* Validate inbound JSON explicitly and return `ApiError` values so surface
  adapters render the right wire error shape.
* Prefer owned, explicit types at module boundaries; preserve the existing
  security invariants (auth, SSRF checks, local-file roots, bounded reads and
  timeouts) when touching them.
* Comments explain *why*, not what; keep them in English.

## Tests

* New behaviour needs a test. Unit/component tests must never require a live
  OpenCode server: script the normalised `CompletionEvent` stream and drive the
  real HTTP pipeline (`build_server` / `app.inject` style helpers used across
  `tests/`).
* Golden fixtures under `tests/fixtures/parity/` are the permanent record of the
  Node oracle's observable behaviour. Do not weaken normalisation rules or
  fixtures to make a change pass; an intentional contract change must be
  justified and reviewed. `cargo test --test golden_fixtures` replays all of
  them plus the architecture guard and ID-normalisation regression.
* Process tests use the scripted fake CLI (`tests/support/fake_cli.rs`) and are
  Unix-gated with a logged skip on Windows; the rest of the suite compiles and
  runs on both platforms.
* Bug fixes need a regression test that fails without the fix.

## Commit messages

This project follows [Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/).
The format is not optional: release notes and change grouping are generated from
it, reviewers rely on the type to triage, and CI rejects a commit that does not
parse. The machine-readable rules live in `src/bin/lint-commits.rs`; run
`cargo run --quiet --bin lint-commits -- --head HEAD` to check your latest
commit before pushing.

### Format

```
<type>(<scope>)<!>: <subject>

<body>

<footer>
```

* **Header** — required, at most 100 characters (the commitlint
  config-conventional default).
* **Body** — optional, wrapped at 72 columns; explain *why* the change is needed
  and any trade-off made. Do not restate the diff. Separate it from the header
  with a blank line.
* **Footer** — optional, separated from the body by a blank line; `BREAKING
  CHANGE:`, issue references, co-authors. Footer lines at most 100 characters.
  Classification is structural: the trailing run of paragraphs whose first line
  is `BREAKING CHANGE:`, `BREAKING-CHANGE:`, or a `Token: ...` footer token is
  footer (so a trailing `Note: ...` paragraph gets the 100-character footer
  limit); colon-prefixed prose elsewhere in the body stays body.

### Types

| Type | Use for |
| --- | --- |
| `feat` | A new user-visible capability: an endpoint, a request field, an option, a surface. |
| `fix` | A bug fix that changes behaviour. |
| `perf` | A change that only improves performance. |
| `refactor` | Internal change with no behaviour difference. |
| `docs` | Documentation only (README, `docs/`, doc comments). |
| `test` | Test-only changes. |
| `build` | Build system, dependencies, `Cargo.toml`, `Dockerfile`. |
| `ci` | CI configuration. |
| `chore` | Maintenance that fits nothing above (gitignore, formatting, scratch cleanup). |
| `revert` | Reverts a previous commit; reference its hash in the body. |

### Scopes

Use the module or concern the commit touches. Pick one; omit it only when the
change is genuinely repository-wide (missing scope is a warning, unknown scope
an error).

`openai` · `anthropic` · `responses` · `models` · `streaming` · `media` ·
`reasoning` · `tools` · `upstream` · `sessions` · `events` · `auth` · `config` ·
`server` · `metrics` · `docs` · `deps` · `build` · `ci` · `release` · `rust` ·
`plan` · `spec`

**Policy note (Rust switchover):** the deleted `commitlint.config.mjs` capped
headers at 72 characters and did not list `rust`, `plan` or `spec`. The Rust gate
deliberately uses the commitlint config-conventional default of **100
characters** for the header and adds the **`rust`, `plan`, `spec`, `build` and
`ci`** scopes so
the committed branch history (headers up to 83 characters, `docs(plan)` and
`docs(spec)` commits) passes the same gate without grandfather lists or
exemptions. Body lines remain capped at 72, footer lines at 100, and all other
rules are unchanged. `plan` and `spec` exist for the committed rewrite
plan/spec history; prefer a module scope for new code and `docs` for
documentation changes.

### Subject rules

* Imperative mood ("add", not "added" / "adds"): the commit completes the
  sentence *"If applied, this commit will …"*.
* Lowercase first letter, no trailing period.
* Describe the effect, not the mechanics: `fix(media): reject IPv6-mapped loopback hosts`
  beats `fix(media): change isPrivateHost regex`.

### Breaking changes

Mark a breaking change with `!` after the type or scope **and** a
`BREAKING CHANGE:` footer that states what breaks and how to migrate.

```
feat(config)!: require an explicit API key

Remove the built-in default key so an unconfigured deployment cannot start.

BREAKING CHANGE: OPENCODE_API_KEYS is now mandatory. Set it in .env
(`opencode-api setup --random`) or start with OPENCODE_ALLOW_NO_AUTH=true.
```

### Examples

```
feat(anthropic): stream thinking blocks with deterministic signatures
```

```
fix(upstream): track the spawned server so shutdown terminates it

The child handle was never stored, so stop() had nothing to kill and every
restart leaked a listener on the internal port.

Refs: #12
```

```
docs(config): document OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS
```

```
build(deps): bump axum to 0.8.9
```

Avoid:

* `update stuff`, `fix bug`, `wip`, `changes` — no information.
* Mixing unrelated changes: a dependency bump plus an endpoint change belongs in
  two commits.
* Commit-per-file. Group by intent.

### Branches and pull requests

* Branch names mirror the commit type: `feat/tool-bridge`, `fix/session-busy`,
  `docs/contributing`.
* Keep the history linear; rebase on `main` rather than merging it back in.
* A pull request should contain one logical change, a description of the
  behaviour change, and the commands you ran to verify it.
* Do not commit `.env`, `target/`, `.opencode-api/` or anything else the
  `.gitignore` covers.

### Pull request checklist

- [ ] `cargo fmt --all -- --check` passes.
- [ ] `cargo clippy --all-targets -- -D warnings` is clean.
- [ ] `cargo test` passes on a fresh clone (the release smoke test is ignored by default).
- [ ] `cargo build --release` succeeds.
- [ ] `cargo test --test smoke_release -- --ignored` passes.
- [ ] `cargo audit` reports no advisory in the locked dependencies.
- [ ] New behaviour is covered by a test (golden fixture where the wire
      contract is involved).
- [ ] `docs/ARCHITECTURE.md` and the relevant reference doc are updated if a
      contract, an environment variable or a wire format changed.
- [ ] No secrets, no debug logging, no commented-out code.
- [ ] Commits follow the convention above.
- [ ] For the Rust switchover/release PR: update `main` branch protection so its
      required checks are `Commit messages` plus `Verify (Rust ubuntu-latest)` and
      `Verify (Rust windows-latest)` instead of the removed `Verify (Node …)`
      entries (otherwise merges stay blocked waiting on check names that no
      longer run).

## Reporting bugs

Include the gateway version (`GET /health`), the OpenCode CLI version
(`opencode --version`), the surface you called, the exact request (redact your
key), the response or SSE frames, and the relevant gateway log lines. Errors from
the upstream provider are surfaced with their original type — for example a
`429 rate_limit_error` with `retry-after` means the OpenCode free tier quota, not
a gateway defect.

## License

By contributing you agree that your contributions are licensed under the MIT
license (see [LICENSE](LICENSE)).
