# OpenCode API — verification record

This document records how the Rust rewrite was verified, the evidence that the
Node/TypeScript implementation was removed only after parity was proven, and the
checks that must stay green on the Rust-only tree. Historical per-task evidence
lives in the repository's git history and in the Rust rewrite plan/spec under
`docs/superpowers/`.

## 1. Parity gate before the switchover (historical, tree `b71a320`)

The last Node/TypeScript oracle tree was verified before any Node source, test,
manifest or script was deleted (Task 19, re-review round 2):

| Check | Result |
| --- | --- |
| Live differential parity (Node oracle vs Rust, same scripted fake upstream/CLI) | **74 scenarios passed** — chat 23, responses 5, anthropic 7, operations 16, errors 5, security 14, process 4 |
| `cargo test` (all Rust targets, including live parity) | **833 passed, 0 failed** |
| `cargo test --test golden_fixtures` | **76 passed** — 74 Node-oracle fixtures + architecture guard + generated-ID/signature regression |
| `cargo clippy --all-targets -- -D warnings` | clean |
| `cargo fmt --check` | clean |
| `pnpm typecheck` | clean |
| `pnpm test` (Node oracle) | **71 files, 1475 passed, 3 skipped** |

The 74 fixtures under `tests/fixtures/parity/` are the Node oracle's normalized
output for every scenario: client responses (status/headers/body/SSE frames),
upstream requests, persisted data files, metrics exposition and, where enabled,
captured gateway logs. They are now the permanent, Node-free executable record of
the wire contract. Normalization is limited to the reviewed allowlist in
`tests/support/parity.rs` (transport artifacts, per-run environment values,
documented dynamic fields, generated-ID identity mapping, runtime-dependent
default metric samples, ordering of concurrent background requests and process
paths/ports). No semantic mismatch was normalized away.

### Parity scope highlights

* All public surfaces: chat, Responses, input tokens, legacy completions,
  embeddings (501), Anthropic messages/count tokens, models, admin, health,
  metrics and root.
* Streaming and buffered paths, reasoning, tool bridging, stop sequences,
  response-format prompts, session reuse/persistence/eviction, stateless cleanup,
  fallback models, operator cancellation, SSE reconnect grace/expiry/heartbeats,
  malformed frames and disconnects.
* Auth variants, admin/metrics keys, CORS, rate limits, key policies, SSRF and
  local-file boundaries, idempotency JSON/SSE replay (including Anthropic),
  prototype-poisoning rejection, body limits and upstream error mapping.
* Process supervision: autostart, restart, log rotation/redaction, CLI discovery
  through `PATH`, signal handling and graceful exit.
* Gateway structured logs: startup, access logs, completion audit line, error
  logs and shared generated request ids across response headers and logs.
* `.env` loading/precedence (cwd `.env` and real-environment precedence) and
  seeded foreign/expired `sessions.json` records.

### Accepted residual coverage limits

These were documented by the parity review rather than claimed as covered:

* **SSE idle watchdog, queue overflow and slow-reader drain timeout** are not
  black-box differential scenarios: they depend on real socket backpressure and
  upstream idle timing that the deterministic scripted fake upstream cannot
  reproduce reliably. They stay covered by Rust unit/component tests
  (`tests/events_test.rs`, `tests/http_stream_test.rs`, `tests/completion_test.rs`).
* **Crash auto-restart** is not a differential scenario (the fake CLI has no
  interleaved crash trigger); `tests/process_test.rs` covers crash/restart and
  stale-child behaviour.
* **Additional gateway log paths** (other error/auth/rejection branches) are
  covered by ported logging tests; the differential logging scenarios pin
  startup, access logs, completion audit, a 404, and generated-request-id
  correlation across access/error/completion logs.
* **Project-root `.env` discovery** (as opposed to a cwd `.env`) is not
  differentially tested to avoid mutating a shared repository root `.env`; the
  loader's file precedence is covered by config tests.
* **Platform limits.** Windows process scenarios compile but skip with a logged
  reason because the scripted fake CLI requires a POSIX shell; cross-platform
  HTTP/golden scenarios are seeded to be path-portable. The four Linux-only
  procfs default metric families and runtime-dependent default metric sample
  values/histogram buckets are excluded by the reviewed metric normalization;
  all application `opencode_api_*` names/types/labels and non-timing values are
  compared exactly.
* **Early-reconnect gap race (fixed in Task 20 review).** The earlier
  intermittent 60 s timeout of `golden_chat_sse_grace_expired` was a real
  production race, not timing noise. If the event hub latched a reconnect gap
  after the prompt response resolved but before the completion task resumed, the
  old code cleared the gap before the queued turn frame was observed, so the
  turn waited for the terminal frame until the request timeout. Completion now
  keeps the gap latched after the prompt response until a turn frame is observed
  or queued, arms `stream_gap` after the first frame, and clears a gap only when
  no turn frame has been queued (preserving the "reconnect during prompt or
  before first frame is ignored" contract). Deterministic tests
  `reconnect_during_prompt_with_queued_turn_frame_counts_as_gap` and
  `reconnect_during_prompt_with_queued_turn_frames_keeps_healthy_turn` in
  `tests/completion_test.rs` cover both sides of the race. The scenario was run
  20 consecutive times after the fix (20/20 passed), the full golden suite
  passes, and no fixture or normalizer was changed.

## 2. Node removal and packaging (Task 20)

After the golden replays above passed with the Rust-only helper
(`tests/support/rust_gateway.rs`), the Node implementation was removed from the
working tree (history remains in git):

* TypeScript sources under `src/**/*.ts` and the whole `test/` tree;
* `package.json`, `pnpm-lock.yaml`, `pnpm-workspace.yaml`, `tsconfig*.json`,
  `vitest.config.ts`, `commitlint.config.mjs`;
* Node-only `scripts/*.mjs` (env setup, dist smoke, Docker healthcheck, commit
  lint range/base, benchmark, operator smoke);
* oracle-only Rust parity targets (`tests/parity_*.rs`, `tests/oracle_smoke.rs`)
  and `tests/support/dual_gateway.rs` after extracting the Rust-only spawn/guard
  helper.

Kept and made Node-free:

* `tests/golden_fixtures.rs`, `tests/support/{rust_gateway,fake_upstream,fake_cli,parity,parity_scenarios,process_parity}.rs`
  and `tests/fixtures/parity/*.json`.
* A Rust Conventional Commit gate, `src/bin/lint-commits.rs`, replacing
  commitlint and the two `.mjs` range scripts. It preserves type/scope/header/
  body/footer rules, adds the `rust`, `plan` and `spec` scopes, and uses the
  commitlint config-conventional 100-character header limit (body stays 72).
  **This is the explicit policy for the Rust gate, accepted at switchover with
  lead sign-off:** the old commitlint config capped headers at 72 and lacked
  `rust`/`plan`/`spec`, which would reject already-committed branch history
  (headers up to 83 characters, `docs(plan)`/`docs(spec)` commits) under a range
  gate. The rationale and exact rules are documented in `CONTRIBUTING.md`; no
  grandfather list or exemption is used. The gate resolves CI push/PR range
  floors the same way (`--pushed`), and has **no** default-ignore exemptions for
  merge or revert subjects. CI job "Commit messages" builds and runs it. The
  footer classifier treats the trailing run of blank-line-separated paragraphs
  whose first line is `BREAKING CHANGE:`, `BREAKING-CHANGE:`, or a
  `Token: ...`/`Token #...` footer token as footer. A trailing `Note: ...`
  paragraph therefore uses the 100-character footer limit; the same prose
  stays body when a later paragraph does not start with a footer token.
  Regression tests pin both classifications.
* `opencode-api setup` replaces `scripts/init-env.mjs` (the subcommand already
  existed; its user-facing messages now name `opencode-api setup`).
* `opencode-api healthcheck` (new small subcommand) replaces
  `scripts/docker-healthcheck.mjs`; it reads `PORT` with the gateway's own rules
  and probes `GET /ready`.

Packaging and CI:

* `Dockerfile`: multi-stage — `opencode-cli` installs the pinned
  `@opencode/cli` npm package and prunes to the platform binary (Node is only
  the installer here), `build` uses `rust:1.85-bookworm` with a cached
  dependency layer, and the final `debian:bookworm-slim` runtime carries only the
  `opencode-api` binary, CA certificates and the bundled CLI. It runs as
  non-root `opencode` (uid/gid 1000), keeps `HOST=0.0.0.0`, `PORT=20123`,
  `/data`, `/workspace`, `OPENCODE_BIN` and `OPENCODE_DATA_DIR` defaults, and its
  `HEALTHCHECK` is `opencode-api healthcheck`. No Node.js runtime is present in
  the final image.
* `docker-compose.yml`: healthcheck uses the binary subcommand; setup comments
  and uid/gid notes updated to the Rust workflow and `opencode` user.
* `.github/workflows/ci.yml`: Node-free "Commit messages" job; `Verify (Rust
  ubuntu-latest)` and `Verify (Rust windows-latest)` matrix running fmt, clippy,
  release build, tests and release smoke; MSRV job on Rust 1.85.0; RustSec
  `cargo audit` job; Docker build/readiness job (also asserts the runtime has no
  `node` and the bundled CLI/version/healthcheck work). Main-push protection
  semantics are preserved: a push to `main` runs only `commit-messages`.
* `.github/workflows/publish.yml`: version checks read `Cargo.toml` and
  `src/version.rs` instead of `package.json`/`src/version.ts`; image probes and
  SBOM/Grype release gate unchanged.
* `.github/workflows/live-integration.yml` was removed: it ran the Node live
  integration suite, which no longer exists.
* `.github/dependabot.yml`: `cargo` replaces `npm`; `github-actions` and `docker`
  entries kept.
* `Cargo.toml`: removed unused runtime crates (`tracing`, `tracing-subscriber`,
  `prometheus`, `dotenvy`, `ipnet`); `async-stream` moved to dev-dependencies
  (tests only). `cargo audit` and `cargo check` confirm the remaining set.

**Repository setting to update with this switchover:** branch protection's
required status checks on `main` previously named "Verify (Node …)" matrix
entries. Update them to the new "Verify (Rust ubuntu-latest)" and
"Verify (Rust windows-latest)" entries; "Commit messages" keeps its name.

## 3. Final Rust-only verification (Task 20 + review fixes)

Run from the repository root on the final tree. `cargo test` is green on a fresh
clone: `tests/smoke_release.rs` is `#[ignore]` by default because it needs
`target/release/opencode-api`. Run it explicitly with `--ignored` after building
the release binary; when explicitly run without the artifact it fails clearly
with the missing path and build command.

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked                                   # clean-state: 780 passed, 1 ignored (smoke)
cargo build --release --locked
cargo test --test smoke_release --locked -- --ignored # explicit release smoke: 1 passed
cargo audit
cargo run --quiet --bin lint-commits -- --head HEAD
```

Results on the final tree (macOS aarch64, rustc 1.100.1):

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | clean (no output) |
| `cargo clippy --all-targets --locked -- -D warnings` | clean (`Finished` with no warnings) |
| `cargo test --locked` with `target/release/opencode-api` removed | **780 passed, 0 failed, 1 ignored** across all test targets (24 result blocks, including a 0-test doctest run); the ignored test is the explicit release smoke |
| `cargo build --release --locked` | succeeded; `target/release/opencode-api` produced |
| `cargo test --test golden_fixtures --locked` | **76 passed, 0 failed** (74 fixtures + architecture guard + ID/signature regression) |
| `cargo test --test smoke_release --locked -- --ignored` | **1 passed** — release binary answered `/health` `200` with `status: "ok"`, then exited 0 after SIGTERM |
| `cargo test --test smoke_release --locked -- --ignored` with `OPENCODE_RELEASE_BIN` missing | fails clearly: `release binary not found at /tmp/does-not-exist-opencode-api.` |
| `golden_chat_sse_grace_expired` repeated | **20/20 passed** after the gap fix (standalone `golden_fixtures` also 76/76) |
| `cargo +1.85.0 check --all-targets --locked --offline` | passed (MSRV toolchain 1.85.0; CI repeats this on Ubuntu) |
| `cargo audit` (cargo-audit 0.23.0) | exit 0, **no vulnerabilities** (advisory DB 1695 advisories, 209 locked crates scanned) |
| `git ls-files` scan | no `.ts`/`.mjs`, `package.json`, `pnpm-*`, `tsconfig*`, `vitest*`, `commitlint*`, `test/` or `scripts/` entries remain |
| `lint-commits` | unit tests 11 passed; accepts the Task 20 commit and the review-fix commits; accepts all 48 branch-history commits (range `main HEAD` / `--pushed`); rejects `Merge branch …`, `Merge pull request …` and `Revert …` default subjects |

The 780 default tests comprise the ported Rust unit/component/integration suite
(including the two deterministic reconnect-during-prompt regression tests), the
76 golden/guard tests, the 11 `lint-commits` rule tests, and the `healthcheck`
port-normalisation test. The default suite needs no Node, no network, no
OpenCode CLI and no prior release build.

### Manual release-binary probe

`target/release/opencode-api` was booted from a scratch working directory with
an isolated `OPENCODE_DATA_DIR`/`OPENCODE_WORKDIR`, a temporary API key,
`OPENCODE_AUTOSTART=false`, `OPENCODE_METRICS_PUBLIC=true`, `HOST=127.0.0.1` and
an ephemeral `PORT`. Observed:

* `GET /` → `200 application/json`, service/version/endpoints body;
* `GET /health` → `200`, `{"status":"ok","service":"opencode-api","version":"2.0.0",...}`
  (a local discovered OpenCode service made `upstream.ready: true` in this run);
* `GET /ready` → `200`, `{"status":"ready",...,"upstream":{"ready":true,"source":"discovered",...}}`;
* `GET /metrics` → `200 text/plain; version=0.0.4`, with `opencode_api_*` process
  and application families;
* `GET /v1/models` with the temporary key → `200`;
* `SIGTERM` → process exited **0**.

The release smoke test independently covers the case where `/health` must answer
with no configured upstream (`OPENCODE_AUTOSTART=false`, no
`OPENCODE_SERVER_URL`, fresh temp environment). It is run explicitly with
`--ignored` after `cargo build --release`; the default `cargo test` leaves it
ignored.

### Manual verification of the Node-free commit gate

```text
$ cargo run --quiet --bin lint-commits -- --head HEAD
✔ fix(rust): close reconnect gap race and clean-state gates HEAD

✔ all 1 commit message(s) follow CONTRIBUTING.md.

$ cargo run --quiet --bin lint-commits -- --message "Merge branch 'main' into x"
✖ Merge branch 'main' into x
    header must be `<type>(<scope>): <subject>`
exit 1
```

`--head HEAD` accepts the Task 20 switchover commit
(`chore(rust): switch runtime and packaging to Rust`) and this review-fix commit;
`--range main HEAD` / `--pushed main HEAD` accept all 48 branch-history commits.

## 3. Final whole-branch review fix wave

The final review's C1/I1/I2/M3 findings were fixed on the same branch:

* **C1 HTTP header-read and idle keep-alive timeouts.** `serve_with_options`
  installs `TokioTimer`, a 60 s `header_read_timeout`, a 5 s between-response
  idle keep-alive timer and Node-compatible header limits; `serve()` keeps the
  production defaults. An incomplete request head receives Fastify's raw 408
  JSON response and the socket closes; an idle keep-alive socket is closed
  without a response after 5 s, and the timer is disarmed while a request or
  streaming body is active (SSE heartbeat gaps survive). `ServerOptions` is the
  internal test seam — no environment variable was added and production limits
  were not widened. Raw-TCP regressions cover partial headers, idle reuse,
  silent idle close and active buffered/streaming responses exceeding the idle
  timeout.
* **I1 Header limits.** Request heads over 16 KiB or carrying more than 1 000
  header lines receive Fastify's raw 431 JSON response and a close. 101
  ordinary headers are accepted; 1 000 header lines are accepted and 1 001 are
  rejected, matching Node 22.24's parser boundary (`maxHeaderSize` 16 KiB and
  its 2 000 header-pair/1 000-line `HPE_HEADER_OVERFLOW` default). Boundary
  tests cover both total header bytes and header count.
* **I2 Fail-closed persisted-state preservation.** A corrupt, wrongly shaped,
  unsupported-version or unreadable `sessions.json`, and a usage or idempotency
  JSONL with unreadable/invalid/unknown records (excluding a first line
  deliberately cut by the bounded tail read), log a warning, keep memory
  working and skip all later writes/resets so the original bytes stay verbatim
  for rollback or repair. Valid v1 records persist as before and a valid v1
  foreign-fingerprint `sessions.json` keeps its replacement behavior. This
  intentionally supersedes Node's silent overwrite per spec §7.6; tests assert
  unchanged bytes after mutation/stop/reset plus the warning.
* **M3 Commit-gate footer classification.** The docs now match the classifier:
  the trailing run of footer-token paragraphs (including a trailing `Note: ...`)
  uses the 100-character footer limit, while colon-prefixed prose earlier in
  the body stays body. Classification tests pin both directions.

Release-binary probe (production defaults, isolated temp data dir,
`OPENCODE_AUTOSTART=false`): a 20 000-byte header returned the 431 Fastify
JSON; 101 headers returned `200`; 1 001 header lines returned 431; a partial
header block returned the 408 Fastify JSON at ~60.0 s; an idle keep-alive
socket closed silently at ~5.0 s with no extra bytes and reuse returned EOF.
Final gates: `cargo fmt --all -- --check`, `cargo clippy --all-targets --locked
-- -D warnings`, `cargo test --locked` (**780 passed, 0 failed, 1 ignored**),
`cargo build --release --locked`, `cargo test --test golden_fixtures --locked`
(**76 passed**), `cargo test --test smoke_release --locked -- --ignored`
(**1 passed**), `cargo audit` (no vulnerabilities), and `lint-commits --head
HEAD` plus range checks all pass.

## 4. Reproducing a fixture change (maintainers only)

Fixtures are the Node oracle's last known-good output and cannot be regenerated
once Node is removed from the tree; restore them from git if accidentally edited.
An intentional contract change needs an explicit, reviewed decision and a new
fixture produced from a known-good reference build, not by deleting or loosening
assertions. The normalization allowlist lives at the top of
`tests/support/parity.rs` and is part of the compatibility boundary in
`docs/ARCHITECTURE.md` §7.
