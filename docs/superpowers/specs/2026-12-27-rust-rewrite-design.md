# OpenCode API Rust rewrite — design

Date: 2026-12-27
Status: Draft for approval

## 1. Intent

Rewrite `opencode-api` from TypeScript/Node.js to Rust without changing observable
behaviour. Existing OpenAI- and Anthropic-compatible clients, operators, dashboards,
scripts, deployment files and the supervised `opencode serve` process must continue
to work against the same configuration and wire contracts.

The rewrite is an in-repo, incremental migration. The current TypeScript
implementation remains the executable oracle until the Rust implementation passes
the parity gates, then the Node runtime implementation is removed and Rust becomes
the only implementation.

Why Rust: one self-contained native binary, explicit concurrency and cancellation,
predictable memory bounds, and compile-time checking of the gateway's many wire and
lifecycle contracts. The rewrite must not use Rust as an excuse for feature drift,
security regressions or a different public API.

## 2. Approaches considered

1. **In-repo incremental Rust port with the TypeScript implementation as oracle
   (chosen).** Add a Rust binary alongside the existing implementation, port module
   by module, and run differential tests against the Node gateway until parity is
   demonstrated. Then delete the Node implementation. Trade-off: both stacks exist
   temporarily; advantage: every behavioural edge case has a live reference and a
   failed port is caught before the old implementation is deleted.
2. **Big-bang Rust replacement.** Replace the complete implementation in one change.
   Less temporary duplication, but 25k lines of source and roughly 40k lines of tests
   cover timing-sensitive SSE, process supervision, SSRF checks and session state.
   A single-pass port would make regressions hard to localize and would leave no
   executable oracle after the swap.
3. **Rust wrapper around Node.** Put a Rust proxy in front of the existing service.
   Quick, but does not satisfy the rewrite: Node remains a runtime dependency and
   native process/stream control is still implemented by Node.

The chosen approach is incremental only in implementation order; the final state is
one Rust implementation, not a permanent side-by-side service.

## 3. Goals

- Preserve every documented HTTP surface and wire contract: OpenAI chat, Responses,
  input-token estimation, legacy completions, models and embeddings; Anthropic
  messages and token counting; health/readiness/root; metrics; admin endpoints.
- Preserve streaming and buffered paths for every completion surface, including SSE
  event order, terminal events, reasoning, tool-call framing, usage and finish
  reasons.
- Preserve environment-driven configuration: the same variable names, defaults,
  validation, clamping, `.env` loading, secret redaction and `GET /admin/config`
  shape. No new required configuration.
- Preserve authentication, key policies, rate limits, idempotency, drain mode,
  CORS, request IDs, body/request/media/SSE limits, timeout and disconnect behavior.
- Preserve upstream integration: client, model catalogue and aliases, variant and
  fallback selection, sticky/persisted sessions, event hub reconnect/watchdog/
  backpressure behavior, turn cancellation, child process discovery/spawn/stop and
  log rotation.
- Preserve the media security boundary: scheme allow-list, private-address and DNS
  rebinding protection, per-hop redirect validation, bounded streaming downloads,
  local-file realpath/root checks, and MIME sniffing/validation.
- Preserve operational state formats and metric names/labels so existing deployments
  can upgrade in place: `sessions.json`, usage ledger JSONL, idempotency JSONL,
  upstream log naming and Prometheus metric series.
- Leave a clean Rust project: `cargo build --release` produces `opencode-api`;
  `cargo test`, `cargo clippy` and `cargo fmt --check` are green; the shipped image
  and scripts no longer require Node or pnpm.

## 4. Non-goals

- No new public endpoints, request fields, model features or admin operations.
- No intentional bug fixes or behavior "improvements" beyond parity. Ambiguous or
  accidental behavior is pinned by tests before it is deliberately changed; any
  later change is a separate request.
- No replacement of the OpenCode CLI runtime or direct calls to model providers.
- No change to the frozen public wire/error contracts in `docs/ARCHITECTURE.md` and
  `docs/API.md` as part of the port.
- No switch to a database, distributed state, async runtime other than Tokio, or
  external service to replace process-local state.

## 5. Anti-goals

A rewrite fails if it:

- removes a security invariant to simplify the Rust implementation;
- returns success with truncated output when an upstream event stream is lost;
- lets a sticky session remain busy or leaks newly created upstream sessions after
  failure/abort;
- loses a credential, prompt, media body or Authorization header into logs or disk;
- changes a public status code, error envelope, finish reason, SSE event name or
  metric label;
- keeps a second Node gateway in production after parity is claimed.

## 6. Constraints

- **Language and repository conventions:** code, comments, logs, errors, tests and
  docs remain English. Conventional Commits remain required.
- **Frozen contract:** the public behaviour and module responsibilities in
  `docs/ARCHITECTURE.md` are the porting specification. Rust internal type names may
  differ, but boundaries such as "adapters only call the completion orchestrator"
  and "upstream calls only go through the upstream client" remain.
- **Compatibility targets:** same default listen address `127.0.0.1:20123`, same
  binary name `opencode-api`, same env vars and defaults, same files and metrics,
  same `opencode` CLI 2.x protocol.
- **Platforms:** preserve the existing Linux and Windows support targets and macOS
  development support. Platform-specific local-file behavior and CLI discovery must
  remain conditional and tested.
- **Security:** caller authentication stays mandatory unless explicitly disabled;
  keys are never logged; upstream secrets are redacted on every persisted/log/read
  path; limits and timeouts are never widened to make a test pass.
- **Runtime model:** one Tokio multi-threaded runtime per process; bounded channels,
  queues, buffers and bodies; cancellation must propagate to upstream HTTP calls and
  media downloads.

## 7. Target architecture

### 7.1 Project layout

During migration, a single Cargo package lives at the repository root:

- `Cargo.toml`, `Cargo.lock`
- `src/main.rs` — process entry, signal handling, runtime startup/shutdown
- `src/lib.rs` and Rust modules under `src/` mirroring the current ownership map
- `tests/` — Rust unit/component/integration and parity tests
- existing TypeScript under `src/**/*.ts`, `test/`, `scripts/` remains untouched as
  oracle until the final switchover commit

Cargo ignores `.ts` files, so source files can coexist temporarily (`src/config.ts`
and `src/config.rs`, `src/upstream/*.ts` and `src/upstream/*.rs`). No TypeScript file
is renamed or modified for the port except where an explicit oracle harness shim is
needed; oracle changes are isolated and documented. At switchover, all Node/TS
sources, tests, pnpm files and Node-only scripts are removed from the working tree
(history remains in git).

### 7.2 Module map

Rust modules own the same responsibilities as the current tree:

| Rust module area | Current owner | Responsibility |
| --- | --- | --- |
| `types`, `errors` | `src/types/*`, `src/errors.ts` | Internal request/event/usage model, `ApiError` taxonomy, OpenAI/Anthropic error envelopes, upstream error mapping |
| `config` | `src/config.ts` | Env/.env parsing, defaults, limits, policies, aliases, fingerprints, instance ID |
| `logging`, `metrics` | `src/logger.ts`, `src/metrics/registry.ts` | Structured redacted logs, Prometheus registry and exact series/labels |
| `auth`, `http/*` | `src/auth.ts`, `src/http/*` | Path classification, key/admin/metrics auth, rate limiters, CORS, request IDs, body/request deadlines, disconnect signals, SSE writer, drain, idempotency, shutdown |
| `media/*` | `src/media/*` | MIME validation/sniffing, budgets, inline/remote/local resolution, private-host classifier, redirects, bounded reads, SSRF-safe dialing |
| `adapter/common/*` | `src/adapter/common/*` | Reasoning/variant logic, tool bridge and incremental parser, stop filter, usage mapping, null stripping, shared media drafts |
| `adapter/openai/*` | `src/adapter/openai/*` | Chat, Responses, input tokens, legacy completions, models, embeddings wire shaping |
| `adapter/anthropic/*` | `src/adapter/anthropic/*` | Messages streaming/buffered, count tokens, Anthropic error/reasoning/tool shaping |
| `upstream/*` | `src/upstream/*` | `OpencodeClient`, discovery, `UpstreamProcess`, `EventHub`, `ModelRegistry`, `SessionStore`, `TurnRegistry`, completion core and operational wrapper |
| `usage`, `routes/*`, `server`, `startup` | matching files | Usage ledger, health/admin/metrics routes, Fastify-equivalent pipeline assembly, warm-up and exit |

Internal Rust APIs are idiomatic and owned by their modules, while preserving the
frozen semantic boundaries and signatures in spirit (for example a scriptable
completion runner for tests, and a single completion orchestrator used by every
surface).

### 7.3 Dependency choices

Keep the dependency set small and justified:

- `tokio` for runtime, timers, signals, process supervision and bounded channels;
- `axum` + `hyper`/`tower` for HTTP server, with a custom response body/SSE layer
  where the Node gateway's headers, disconnect, backpressure and hijack behavior
  cannot be expressed by defaults;
- `reqwest` with rustls and native roots (plus optional `NODE_EXTRA_CA_CERTS` PEM
  roots for private-CA deployments), streaming bodies, disabled automatic
  redirects/decompression, and a custom DNS resolver for validated-address pinning;
  alternatively `hyper-util` directly if reqwest cannot meet the pinning/header
  requirements;
- `serde`/`serde_json`, `bytes`, `futures-util`, `tokio-stream`, `async-stream`;
- `tracing` + `tracing-subscriber` for structured logs;
- `prometheus` or `prometheus-client` only if its text exposition matches the
  current metrics output; otherwise a small internal registry with tests;
- `url`, `uuid`, `base64`, `sha2`, `hex`, `regex`, `ipnet`, `mime`/`infer`-style
  helpers as needed, `dotenvy` for `.env`, `tower-http` only if it does not alter
  Fastify-equivalent behavior;
- `tempfile`/test-only crates for fixtures.

New dependencies require justification in the dependency manifest/PR, `cargo deny`
or `cargo audit` clean, and license compatibility. No async runtime or HTTP stack
duplication.

### 7.4 Request lifecycle mapping

The Fastify hook order in `src/server.ts` is the behavioral reference. Rust must
run the equivalent ordered stages: request ID and raw-path capture, early metrics
accounting and close fallback, CORS, body deadline and public-body rejection,
OPTIONS preflight, auth, rate limit, drain, body parsing/limit, timeout adjustment,
idempotency replay/capture, per-key admission, route handler, error/not-found
envelopes, then response completion metrics. Path routing and surface selection
must use the matched route/percent-decoded rules of `classifyPath()`, not raw URL
comparisons.

Streaming routes create their writer only after validation, pass the client
disconnect signal into the completion orchestrator, apply backpressure with the
configured drain timeout, always close the writer, and balance
`activeStreams` in `finally`. `runCompletionCore` and its operational wrapper keep
the same stages: model resolution, variant selection, session acquire/create,
event subscription before prompt, prompt, event interpretation, usage/cost,
fallback only before output, turn registration/cancellation, single settlement,
and sticky-session release/cleanup on every exit.

### 7.5 State and protocol compatibility

- Persist and read the same JSON/JSONL envelopes and fields, including session
  fingerprint, possible leftovers, usage history and idempotency entries. Hashes
  and fingerprints use the same algorithms and input normalization as the current
  code.
- Emit the same Prometheus metric names, types, labels and bounded label sets.
- Keep upstream child log naming/rotation, secret redaction (including split-line
  cases), stderr tail bounds and error-to-HTTP mapping.
- Keep exact SSE `event:`/`data:`/comment framing and ordering per surface, and
  preserve JSON field names, null/omission distinctions, headers, status codes and
  error bodies.
- Preserve environment variable semantics in `docs/CONFIGURATION.md`, including
  `.env` precedence, validation failures and startup warnings.

### 7.6 Compatibility boundaries

"Unchanged behaviour" means the observable contracts below. These boundaries are
part of the design so the differential harness has a fixed, reviewable definition of
parity.

- **HTTP semantics:** preserve method routing, status codes, gateway/documented
  response headers (names compared case-insensitively, values exact), content types,
  JSON structure/types/values including error bodies and branched-on `code`/`param`
  fields, SSE frame events/data/order/comments, redirects (none), auth challenges,
  limits, timeouts and connection-abort outcomes. Not part of the contract: header
  casing/order, `Date`/`Server`/`Connection`/`Keep-Alive`, chunk boundaries and
  transfer framing, TLS handshake details and whitespace/object-key order or
  equivalent numeric spellings in JSON. Malformed-request handling must still pass
  through request-id/CORS/error-envelope/failed-auth-limit/metrics semantics; the
  harness may normalize only the transport artifacts listed here. Every
  normalization rule is explicit in the harness and reviewed; any unexplained
  mismatch fails the gate and no gateway-originated semantic mismatch ships as
  "explained".
- **Logs:** preserve Pino-compatible JSON line fields for the gateway's own events
  (`level`, ISO `time`, `service`, `instance`, `msg`, request/error serializers,
  custom fields), message/level vocabulary, `[redacted]` treatment and the rule that
  query strings/prompts/headers/credentials never appear. Preserve the
  `OPENCODE_LOG_LEVEL` and `OPENCODE_LOG_PRETTY` knobs; pretty mode is an equivalent
  human-readable rendering, not a byte-for-byte `pino-pretty` clone, and may fall
  back to JSON as today. Tests assert required fields, levels, serializers and secret
  absence rather than timestamp precision or color escapes.
- **Ambient runtime environment:** the compatibility surface is the project's
  documented application env vars, `.env` handling and OpenCode CLI protocol.
  Node-only runtime tuning such as `NODE_OPTIONS` and
  `NODE_TLS_REJECT_UNAUTHORIZED` is not emulated (disabling TLS verification is not
  carried forward as a security regression). For private-CA deployments,
  `NODE_EXTRA_CA_CERTS` is honoured as an additional PEM trust bundle on the Rust
  TLS client, in addition to native system roots; this is documented in
  `docs/CONFIGURATION.md` and tested.
- **Persisted state and rollback:** Rust reads and writes the existing v1
  `sessions.json`, usage-ledger JSONL and idempotency JSONL formats, and reads/writes
  upstream logs at the same paths. Format compatibility is permanent, not just
  migration-only, so rolling back to the last Node release after cutover does not
  corrupt or strand state. Unknown/newer versions fail closed with the documented
  error behavior rather than being silently overwritten. The same rule applies to
  Prometheus metric names/types/labels, which are public monitoring contracts.

## 8. Parity strategy

Parity is established at three levels, because the existing unit tests use an
in-process scripted completion runner while production behavior includes real HTTP
and child-process boundaries.

1. **Ported unit/component tests.** Port the behavioral assertions from the
   existing 40k-line suite to Rust tests alongside each module. Pure functions
   (errors, MIME, SSRF host classification, tool parser, stop filter, reasoning,
   usage, config/policy parsing, request validators) get table and property tests.
   Orchestrator tests use a scriptable completion event source and fake upstream
   client/hub/process.
2. **Differential black-box harness.** Run the Node oracle and Rust binary against
   the same scripted fake OpenCode HTTP server and fake `opencode` executable.
   Compare requests received by the fake upstream and complete client-visible
   responses: status, headers (excluding irrelevant Date/transport defaults),
   JSON bodies, SSE frame sequences, timing-sensitive event ordering, child
   lifecycle side effects, persisted files and metrics exposition. Cover streamed
   and buffered paths, errors, fallback, cancellation, reconnect, slow readers and
   drain/shutdown.
3. **Security and failure-injection tests.** Dedicated cases for auth/rate-limit/
   key policies, SSRF redirects/DNS rebinding/private hosts, local-file races/root
   escapes, attachment budgets/omissions, malformed SSE/frames, stream loss,
   timeouts, secret redaction and bounded-memory cutoffs. Existing live integration
   tests remain opt-in against real OpenCode quota; unit/parity tests never require
   network or a real CLI.

Switch gate: all ported Rust tests pass, differential harness has zero unexplained
mismatches across the endpoint/config matrix, `cargo clippy --all-targets -- -D
warnings` and `cargo fmt --check` pass, release smoke boots and serves `/health`,
and docs updated. Only then may Node source/runtime and TS test oracle be removed.

## 9. Migration phases

1. **Baseline and harness (Node unchanged).** Tag/freeze the oracle commit; build
   fake upstream server/CLI fixtures and differential runner; define the endpoint
   and env configuration matrix; record current test coverage and metric schema.
2. **Foundation.** Cargo package/binary, types, errors, usage, config, logging,
   metrics, auth/path classification, HTTP middleware skeleton, health/root/admin
   scaffolding, shutdown signals. Port pure-module tests first.
3. **Upstream core.** HTTP client, model catalogue/resolve, process supervisor and
   discovery, event hub, session store, turn registry, completion orchestrator and
   operational wrapper, usage ledger. Gate on event-ordering, reconnect, timeout,
   cancellation, session cleanup and fallback parity.
4. **Media and shared adapters.** MIME/sniffing, SSRF-safe resolver, local-file
   checks, budgets, reasoning/tools/stop/usage helpers. Gate on security fixtures.
5. **Public surfaces.** OpenAI chat/responses/input_tokens/completions/models/
   embeddings, Anthropic messages/count_tokens, SSE writer, idempotency, key
   policies, drain. Gate on streamed+buffered differential parity.
6. **Operations and packaging.** Admin diagnostics, log rotation/redaction,
   persistence compatibility, Dockerfile multi-stage Rust build, scripts, CI
   (`fmt`, `clippy`, `test`, release smoke, audit), docs. Run full differential gate.
7. **Switchover cleanup.** Remove Node/TS implementation, pnpm/vitest/tsx artifacts
   and Node-only scripts; retain only Rust toolchain and optional live integration
   tests. Update README/CONTRIBUTING/ARCHITECTURE/API/CONFIGURATION/VERIFICATION to
   describe the Rust project and verify from a clean checkout.

Each phase lands in Conventional Commit-sized changes on a feature branch and keeps
the Node oracle buildable until phase 7. No phase may claim parity based only on
compilation or happy-path tests.

## 10. Known risks and mitigations

- **SSE/timing edge cases:** explicit event-order fixtures, fake upstream controls
  for chunk boundaries, reconnects, idle watchdogs and slow consumers; never replace
  streams with buffered handling.
- **Cancellation leaks under Tokio:** structured cancellation with child tokens and
  `Drop` guards; tests assert upstream calls aborted, sessions released/deleted,
  active-stream gauge balanced and turn ledger settled once.
- **SSRF/DNS rebinding:** validate and pin every hop; no automatic client redirects
  or decompression; integration-level DNS/redirect fixtures.
- **Incremental tool-call parser:** port the single drain path, fence look-behind
  bound and declared-name allow-list; property tests over arbitrary chunk splits
  must match buffered parsing.
- **Persisted state/downgrade compatibility:** fixture files produced by the Node
  implementation are read by Rust; Rust writes are read back by the oracle during
  migration.
- **Error/log surface drift:** snapshot status/headers/error bodies and assert log
  event fields plus secret absence; keep framework-generated Fastify codes mapped
  deliberately where clients may branch on them.
- **Scope creep:** every behavior change discovered during porting is logged as a
  separate follow-up unless required for parity; the port itself does not redesign
  the product.

## 11. Decisions already made

- Incremental in-repo Rust rewrite with Node as executable oracle (user-approved).
- Single final Rust implementation; no permanent side-by-side runtime.
- Root Cargo package and `opencode-api` binary; existing `opencode` CLI remains the
  upstream child.
- Preserve public wire, config, persisted-state and metric contracts; internal
  module APIs may be idiomatic Rust as long as boundaries and tests still pin the
  frozen behavior.
- Node/TS implementation is deleted only after the full parity gate passes.
- Compatibility boundaries follow §7.6: semantic HTTP/SSE/wire parity, Pino-shaped
  redacted logs, documented application env vars plus `NODE_EXTRA_CA_CERTS`, and
  permanent v1 state/metric compatibility for rollback.
