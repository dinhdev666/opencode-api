# AGENTS.md

Guidance for AI coding agents working in this repository. Humans are welcome to
read it too — it is the shortest path to a change that fits the codebase.

## What this project is

**OpenCode API** is a Rust gateway (Cargo package `opencode-api`, library
`opencode_api`) that exposes the AI models reachable by the **OpenCode CLI 2.x**
runtime through OpenAI-compatible (`/v1/chat/completions`, `/v1/responses`) and
Anthropic-compatible (`/v1/messages`) endpoints, with SSE streaming, vision/media
input, thinking effort and tool calling. Default port **20123**. The binary is
`opencode-api`; its `setup` subcommand manages `.env` and its `healthcheck`
subcommand is the container readiness probe. No Node.js runtime is part of the
project.

The gateway spawns and supervises its own `opencode serve` child process and
translates between the public wire formats and the OpenCode HTTP API.

## Read before changing anything

1. `docs/ARCHITECTURE.md` — the frozen internal contract, the module boundaries
   and every verified upstream fact.
2. `src/upstream/completion.rs` — the single orchestrator every surface goes
   through.
3. `src/types/internal.rs` — the normalised request/event model.
4. `CONTRIBUTING.md` — coding standards and the commit message convention.
5. `docs/superpowers/specs/2026-12-27-rust-rewrite-design.md` — the rewrite's
   compatibility boundaries (§7.6) and permanent v1 state/metrics contracts.

## Commands

```bash
cargo build --release                     # binary: target/release/opencode-api
./target/release/opencode-api setup       # .env with the default key sk-dummy-123
./target/release/opencode-api             # serve http://127.0.0.1:20123
cargo run                                 # quick development build
cargo fmt --all -- --check                # formatting gate
cargo clippy --all-targets -- -D warnings # lint gate
cargo test                                # unit/component/process/golden tests, Node-free, green on a fresh clone
cargo test --test golden_fixtures         # Node-oracle golden replays + architecture guard
cargo build --release && cargo test --test smoke_release -- --ignored  # release binary /health + clean SIGTERM shutdown
cargo audit                               # RustSec advisory gate (cargo install cargo-audit --locked)
cargo run --quiet --bin lint-commits -- --head HEAD              # lint HEAD's commit message
cargo run --quiet --bin lint-commits -- main HEAD                # every commit in a range, merges included
cargo run --quiet --bin lint-commits -- --message "<subject>"    # lint one raw subject
```

`main` is protected: never commit to it directly. Work on a branch
(`feat/...`, `fix/...`, `docs/...`), push it, and open a pull request — CI
(`.github/workflows/ci.yml`) must pass before it can be merged. Required checks
are "Commit messages" and the "Verify (Rust …)" matrix entries; a push to `main`
runs only `commit-messages`.

The commit-message gate is the Rust binary `src/bin/lint-commits.rs`. It has no
default-ignore exemptions: `Merge branch …`, `Merge pull request …` and `Revert …`
subjects are checked like any other, so a merge commit must carry a conventional
subject (for example `chore(release): merge the eighth audit pass`) rather than
git's default one. Its rules live next to the types/scopes in that file and in
`CONTRIBUTING.md`.

Never start another server on port 20123 while one is running, and prefer the
in-process server/router test helpers over real sockets in unit tests.

## Non-negotiable invariants

* **The internal contract is frozen.** Changing a public item in
  `src/types/internal.rs`, `src/errors.rs`, `src/upstream/*` or
  `src/adapter/common/*` means updating every call site **and**
  `docs/ARCHITECTURE.md` in the same change. Compatibility boundaries are spec
  §7.6: semantic HTTP parity, Pino-shaped logs, documented env vars plus
  `NODE_EXTRA_CA_CERTS`; do not emulate `NODE_OPTIONS` or
  `NODE_TLS_REJECT_UNAUTHORIZED`.
* **Permanent v1 compatibility.** `sessions.json`, the usage-ledger JSONL, the
  idempotency JSONL, upstream log naming/rotation and the exact Prometheus
  metric names/types/labels must stay readable/writable so rollback to the last
  Node release is safe. Do not silently overwrite unknown/newer formats.
* **English only** — code, comments, doc comments, logs, errors, tests, docs,
  commits.
* **Two entry points, no direct upstream calls.** Adapters use
  `ctx.completion.run()` / `ctx.completion.collect()`; anything else upstream goes
  through `ctx.client`. Never call `reqwest` or the upstream client from an
  adapter, and never call a model provider directly. The static guard in
  `tests/golden_fixtures.rs` enforces the allowlists.
* **Both paths always.** Every change to a completion surface must work streamed
  *and* buffered. Streaming handlers create their SSE writer only after
  validation (so pre-stream failures still return a real HTTP status), always
  close it, propagate disconnect/cancellation, apply backpressure with the drain
  timeout, and balance `activeStreams` in every exit path.
* **No new runtime dependency without justification.** Keep the manifest's
  dependency set small and justified; a new crate needs a reason and a clean
  `cargo audit`.
* **Security invariants stay intact**: auth is mandatory unless explicitly
  disabled, timing-safe key comparison, SSRF allow-list/private-IP checks/DNS
  pinning/per-hop redirect validation, bounded streaming reads, and local files
  opt-in with realpath/root/fd checks. Never widen body limits, attachment caps
  or timeouts to make a test pass.

## Upstream facts that cause bugs when forgotten

These were verified against `opencode serve` 2.3.2; re-read
`docs/ARCHITECTURE.md` §2 for the details.

* Attachments only accept `data:<mime>;base64,…` or `file://` URIs. Plain
  `http(s)` URLs are rejected, so remote media must be fetched and inlined.
* `/api/event` is a single global SSE stream; frames are `data: {json}` with the
  discriminator **inside** the JSON (`type`), plus `: heartbeat` comments. The
  stream is volatile. A mid-turn reconnect is **not** reconciled from
  `GET /api/session/{id}/message`: completion keeps a 5 s grace window for the
  terminal event and otherwise fails the turn with `503 event_stream_lost`.
* `time.released` is in **milliseconds**; OpenAI's `created` is in seconds.
* The free tier answers `429 provider.free-limit` with `retryAfterMs`. A live test
  failing with 429 is an environment problem, not a code defect — do not "fix"
  it by loosening assertions; skip the model call instead.
* Function calling cannot be passed natively: the client's tools are rendered
  into the prompt and parsed back from `[[OPENCODE_TOOL_CALL]]` envelopes. When a
  request declares tools, the session is created with `deny` rules for the
  agent's built-in actions so the model does not answer with its own shell/web
  tools instead.
* A sticky session record must never stay `busy: true` after an abort, timeout or
  failure. `execute()` releases it in `finally`; keep it that way.
* Session-create failures and first-turn failures delete created upstream
  sessions best-effort; sticky release/cleanup runs on every exit path.

## Where to change what

| Change | Where |
| --- | --- |
| A new public endpoint | `src/adapter/<surface>/…` + route registration + call it in `src/server.rs` + document in `docs/API.md` |
| A new request field | the surface adapter's validation, then `InternalRequest` if the orchestrator needs it |
| A new environment variable | `src/config.rs` **and** `.env.example` **and** `docs/CONFIGURATION.md` |
| Thinking-effort behaviour | `src/adapter/common/reasoning.rs` |
| Tool envelope or transcript format | `src/adapter/common/tools.rs` |
| Media source handling (SSRF, size caps, path roots) | `src/media/resolve.rs`, `src/media/mime.rs` |
| Prompt composition / session reuse | `src/upstream/completion.rs`, `src/upstream/sessions.rs` |
| Upstream process lifecycle | `src/upstream/process.rs`, `src/upstream/discovery.rs` |
| TLS trust / upstream client | `src/upstream/tls.rs`, `src/upstream/client.rs` |
| Metrics | `src/metrics/registry.rs` + increment where the event happens |
| Structured logs / redaction | `src/logger.rs` |
| Setup / container health probe | `src/main.rs` (`setup`, `healthcheck`) |
| Commit-message rules | `src/bin/lint-commits.rs` + `CONTRIBUTING.md` |

## Testing rules

* Unit/component tests must not need a live OpenCode server or network access.
  Script the normalised `CompletionEvent` stream through the test helpers in
  `tests/` and drive the real HTTP pipeline; `tests/support/fake_upstream.rs`
  and `tests/support/fake_cli.rs` provide scripted upstream/CLI fixtures for
  integration and process tests.
* Add a regression test for every bug fix; it must fail before the fix.
* Assert on documented behaviour (wire shape, finish/stop reason, SSE ordering,
  status codes), not incidental formatting.
* Golden fixtures (`tests/fixtures/parity/*.json`) were captured from the last
  Node oracle and are permanent. Do not edit or weaken them or the normalisation
  allowlist in `tests/support/parity.rs` to make a change pass; an intentional
  contract change needs explicit justification and review.
* The static architecture guard and generated-ID/signature regression live in
  `tests/golden_fixtures.rs` and must stay green.
* `tests/smoke_release.rs` is ignored by default so `cargo test` is green on a
  fresh clone; run it explicitly with `--ignored` after `cargo build --release`.
  It fails clearly if `target/release/opencode-api` is missing.

## Before you finish

1. `cargo fmt --all -- --check` — clean.
2. `cargo clippy --all-targets -- -D warnings` — clean.
3. `cargo test` — green on a fresh clone (release smoke ignored by default).
4. `cargo build --release` — clean.
5. `cargo test --test smoke_release -- --ignored` — release binary answers
   `/health` `200`/`status: ok` and exits cleanly on SIGTERM.
6. `cargo audit` — no advisory in locked dependencies (CI merge gate).
7. Docs updated when a contract, env var or wire format changed.
8. No secrets, no debug logging, no commented-out code, no scratch files
   (`.recon/`, `target/`, `.opencode-api/` are ignored and should not be committed).
9. Commit with a Conventional Commit message (for example
   `fix(sessions): release the slot after a timeout`); `lint-commits` checks it
   against the rules in `src/bin/lint-commits.rs`.
