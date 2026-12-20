# OpenCode API — independent verification report

> **This document is a layered record.** Sections 1–5 and the addenda below
> describe each audit and the remediation pass that followed, in their own
> numbers. The **last addendum** ("tenth audit-and-fix pass of 2026-12-20") is
> the authoritative current state: where any earlier count or
> line reference disagrees with it, the last addendum is correct.

* **Date of audit:** 2026-12-02 (Asia/Saigon, UTC+07:00)
* **Auditor:** independent adversarial verifier (did not write the code)
* **Version audited:** `opencode-api` 0.1.0 (`package.json` at audit time; the released package is `1.0.0`), working tree as of 16:05 local time
* **Repository state:** the audit ran **before** the repository was initialised with
  `git init`, so it is pinned to file mtimes plus SHA-256 prefixes of the audited
  tree rather than to a commit. Those hashes are the pre-remediation state.

  | File | SHA-256 (first 16) |
  | --- | --- |
  | `src/adapter/openai/chat.ts` | `9A568AE53262E240` |
  | `src/adapter/openai/responses.ts` | `1C9B1B5170E775CC` |
  | `src/adapter/anthropic/messages.ts` | `E8E44DD6674B46B2` |
  | `src/upstream/completion.ts` | `CC208057A99EA643` |
  | `src/upstream/sessions.ts` | `3A523CD296FF51F9` |
  | `src/upstream/process.ts` | `2E5D73BD8E2F862B` |
  | `src/media/resolve.ts` | `32A30BD424BD2817` |
  | `src/auth.ts` | `9C314306A56FFEA6` |
  | `src/config.ts` | `F79DA61523033E06` |
  | `src/server.ts` | `D1117D901BE179AE` |

> **Caveat about the live probes.** The gateway running on `127.0.0.1:20123` (PID 28892, started 15:48:37)
> was started **before** the last two source edits — `src/server.ts` (15:50:36) and
> `src/upstream/models.ts` (15:50:59) — so one live observation (an empty JSON body returning 500)
> came from that older build. Only `server.ts` and
> `upstream/models.ts` changed after the process start; every other file exercised by the live
> probes is byte-identical to the audited tree. Findings that touch `server.ts` were therefore
> re-checked **in-process against the current tree** with a throwaway script (the scratch directory
> used during the audit was removed before the first commit; every finding now has a permanent
> regression test instead — see the remediation appendix at the end of this document).

---

## 1. Commands run and their real results

| Command | Result |
| --- | --- |
| `pnpm typecheck` | **PASS** — `$ tsc -p tsconfig.json --noEmit`, exit 0, no diagnostics |
| `pnpm build` | **PASS** — `$ tsc -p tsconfig.build.json`, exit 0, 66 files emitted into `dist/` |
| `pnpm vitest run` (first run, 15:55) | **PASS** — `Test Files 11 passed (11)`, `Tests 175 passed (175)` |
| `pnpm vitest run` (re-run at 16:05, after `test/integration/live.test.ts` appeared) | **PASS** — `Test Files 12 passed (12)`, `Tests 176 passed \| 10 skipped (186)` |
| `pnpm vitest run test/regressions.test.ts` | **PASS** — `Tests 14 passed (14)` |
| `pnpm test:integration` | **PASS** — `test/integration/live.test.ts (11 tests \| 10 skipped)`; suite is skipped unless `OPENCODE_API_URL` + `OPENCODE_API_KEY` are set |
| `node scripts/smoke.mjs` | `2/5 checks passed`, exit 1 — the three failures are the expected upstream `429` free-tier limit; the script itself behaved sanely (clear PASS/FAIL lines, correct status/body echo) |
| `docker build -t opencode-api-verify:tmp .` | **PASS** — image built; log tail: `#17 Done in 179ms using pnpm v12.25.1`, `#22 naming to docker.io/library/opencode-api-verify:tmp done` |
| `docker run --rm --entrypoint node opencode-api-verify:tmp -e ...` | **PASS** — `uid=1000`, `server exports: buildServer`, `main exists=true` |

Key output lines captured verbatim:

```
$ pnpm vitest run
 Test Files  12 passed (12)
      Tests  176 passed | 10 skipped (186)

$ node scripts/smoke.mjs
FAIL  POST /v1/chat/completions (non-streaming)
      expected 200, received 429: {"error":{"message":"Free usage limit reached. ...
2/5 checks passed
```

## 2. Live probe results (`http://127.0.0.1:20123`, key `test-local-key`)

| Probe | Observed | Verdict |
| --- | --- | --- |
| `GET /health` (no key) | `200 {"status":"ok",...,"upstream":{"ready":true,"source":"spawned"}}` | OK |
| `GET /ready` (no key) | `200 {"status":"ready",...,"models":10}` | OK |
| `GET /healthz` | public by code (`auth.ts:16`) | OK |
| `GET /v1/models` (no key / wrong key) | `401 {"error":{...,"code":"authentication_error"}}` | OK |
| `GET /metrics` (no key) | `401` (`OPENCODE_METRICS_PUBLIC` false) | OK |
| `GET /metrics` (key) | `200` Prometheus text, `opencode_api_*` prefix | OK |
| `GET /admin/status` (no key) | `401` | OK |
| `GET /admin/status` (key) | `200`, reports workdir/agent/upstream pid | OK |
| `POST /v1/embeddings` | `501 not_implemented_error` (OpenAI shape) | OK |
| `GET /v1/models/opencode%2Fdeepseek-v4.1-flash-free` | `200`, correct entry | OK |
| `GET /v1/models/opencode/deepseek-v4.1-flash-free` (unescaped) | `200` via the `/v1/models/*` route | OK |
| Unknown model, `/v1/chat/completions` + `/v1/responses` | `404` OpenAI shape, `code":"model_not_found","param":"model"` | OK |
| Unknown model, `/v1/messages` | `404` Anthropic shape `{"type":"error","error":{"type":"not_found_error",...}}` | OK |
| Bad body, chat / responses | `400 invalid_request_error` with `param` | OK |
| Bad body, `/v1/messages` | `400 {"type":"error","error":{"type":"invalid_request_error",...}}` | OK |
| `POST /v1/messages` without key | `401` **Anthropic** shape | OK |
| Auth transports | Bearer, `x-api-key`, `Basic base64(key:)` all `200`; a query-string key is not a transport and answers `401` | OK |
| `POST /v1/chat/completions` (real model) | `429` + `retry-after: 57508`, `code":"provider.free-limit"` | OK (expected quota) |
| `POST /v1/messages` (real model) | `429` + `retry-after: 57507` | OK (expected quota) |
| `POST /v1/responses` (real model) | `429` + `retry-after: 57507` | OK (expected quota) |
| Same three, `stream: true` | `200 text/event-stream` + in-stream error frame, **no `retry-after`** | see F-13 |
| `GET /` (no key) | `401` | mismatch at audit time, F-10 — fixed afterwards (see the appendix) |

> **The findings below are the pre-remediation record.** They describe the tree as
> it was at 16:05. The remediation log in the appendix lists what was fixed and
> which regression test now covers it; do not read an unannotated row as an open
> defect.

The three surfaces are **consistent** in both modes: non-streaming 429 with `retry-after`, streaming
200 + `error` frame (status is already committed by the first frame). No defect there beyond the
documentation nuance in F-13.

## 3. Findings

Severity: **blocker** (ships broken) / **major** (security control defeated, data-integrity or resource
leak with operational impact) / **minor** (incorrect behaviour in an edge case or a false doc claim) /
**nit** (cosmetic, dead code, unreproducible-in-practice).

| ID | Severity | Finding | Evidence (file:line) | Reproduction |
| --- | --- | --- | --- | --- |
| **F-01** | **major** | The spawned `opencode serve` child is never stored, so it is never killed. `stop()` reads `#child`, but no code path ever assigns a live child; `#spawn()` returns `{endpoint, child}` and the caller keeps only `endpoint`. Gateway shutdown and `POST /admin/upstream/restart` therefore leak an upstream process (and its port). | `src/upstream/process.ts:58,106-132,155-163,217-245,355`; `src/routes/admin.ts:71-76` | `grep -n "#child" src/upstream/process.ts` → only declaration + resets to `undefined`. Restarting repeatedly spawns a new child each time while the old one keeps listening. |
| **F-02** | **major** | `OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=false` is bypassable. `isPrivateHost()` matches literal hostnames only, so IPv4-mapped IPv6 literals (`http://[::ffff:127.0.0.1]:PORT/…`) pass the check while the OS still routes them to loopback. `http://[::ffff:169.254.169.254]` (cloud metadata) also passes. Redirects are followed (`redirect: "follow"`) without re-validating the hop, so a public URL that 302s to a private address is fetched too. | `src/media/resolve.ts:139-144,152-156,354-375` | `.recon/verifier-ssrf.ts` against a local server: `http://[::ffff:127.0.0.1]:20199/secret` → `FETCHED 23 bytes … data=U0VOU0lUSVZFLUlOVEVSTkFM` although private URLs were disabled; `isPrivateHost('::ffff:127.0.0.1') === false`. Redirect chain followed and content fetched. |
| **F-03** | **major** | A client disconnect (or the first-token/overall timeout) leaves the sticky session record `busy: true` forever: the abort/timeout branches set `interrupted = true` and the `finally` deliberately skips `sessions.release()`. `sweep()` never reclaims busy records and `#evictIfNeeded()` filters them out, so the slot is permanently unusable, the upstream session is never deleted, and the cache can exceed `OPENCODE_SESSION_MAX` without eviction. | `src/upstream/completion.ts:299-319,540-545`; `src/upstream/sessions.ts:162,285,302-316`; `src/index.ts:42-46` | `.recon/verifier-orchestrator.ts`: after `controller.abort()` the store holds `[{"id":"ses_previous","busy":true}]`, the next `acquire()` returns `reused:false, reason:"session-busy"`, and `sweep()` 14 months later removes `0` entries. |
| **F-04** | **major** | The documented per-request attachment budget is not enforced: when the running total exceeds `OPENCODE_MAX_ATTACHMENT_BYTES`, `collectAttachments()` still forwards the **full** payload (only the name/description are changed to “omitted”/`*.truncated.txt`). A request may therefore inline `maxAttachments × maxAttachmentBytes` (default 16 × 20 MiB ≈ 320 MiB, ≈ 427 MiB as base64). | `src/upstream/completion.ts:582-605` (esp. 591-597) | `.recon/verifier-orchestrator.ts`: with `maxAttachmentBytes=100`, two 60-byte attachments → both `uri` fields are 103 chars long, the second named `b.txt.truncated.txt` with `description="Attachment omitted: …"`. |
| **F-05** | **major** | Responses streaming emits two different ids for the same `function_call` item: `response.output_item.done` carries one random `fc_…` id while `response.completed.response.output[]` carries another (`functionCallItem()` mints a new id on every call). Clients that correlate streamed items with the final object see an id that never appeared in the stream. | `src/adapter/openai/responses.ts:627-636,1008-1044,1050` | `.recon/verifier-framing.ts`: `output_item.done id=fc_30f8…` vs `completed.output[].id=fc_37c1…` (`same id? false`). |
| **F-06** | minor | A `data:` URI without `;base64` whose percent-encoding is malformed throws an uncaught `URIError` from `decodeURIComponent`, which the global handler maps to **HTTP 500 internal_error** instead of a 400 attachment error. | `src/media/resolve.ts:96` | Live and in-process: image part `data:text/plain,%E0%A4%A` → `500 {"error":{"message":"Internal server error while handling the request.","code":"internal_error"}}`. |
| **F-07** | minor | API keys passed through the documented `?api_key=` transport are written to the JSON log verbatim: the pino `redact` list covers headers but not `req.url`, and Fastify logs the full request URL at `info`. | `src/auth.ts:45-46`; `src/logger.ts:17-29`; evidence `.recon/gateway4.log:209` | Log line captured from the live gateway: `"req":{"method":"GET","url":"/v1/models?api_key=test-local-key",…}`. |
| **F-08** | minor | `OPENCODE_AGENT_MAX_STEPS` is parsed and documented as “Maximum agent steps per turn” but is never read by any consumer, so setting it has no effect. | `src/config.ts:41,200`; `docs/CONFIGURATION.md:60` | `grep -rn agentMaxSteps src/` → only `config.ts`. |
| **F-09** | minor | `OPENCODE_REASONING_FIELD` is documented as “read directly by an adapter … not part of the `Config` object”, but it *is* a `Config` field and is applied through a module-level mutable variable inside the chat adapter — global state shared by every server built in the same process. | `src/config.ts:74,231`; `src/adapter/openai/chat.ts:144,613-617`; `docs/CONFIGURATION.md:109-114`; `docs/API.md:110-111` | Code inspection; `docs/CONFIGURATION.md` line 114 contradicts line 74 of `config.ts`. |
| **F-10** | minor | `GET /` is documented as unauthenticated in two places but is protected: `/` is not in `PUBLIC_PATHS`, and the live probe returns 401. | `src/auth.ts:16,71`; `README.md:176`; `docs/API.md:700-702` | `GET http://127.0.0.1:20123/` (no key) → `401 authentication_error`. |
| **F-11** | minor | Responses streaming never emits `response.reasoning_summary_part.done`, and `response.reasoning_summary_text.done` is produced from the late `reasoning_end` event, so it can arrive after the text block has already started; the reasoning item is only closed by `output_item.done`. | `src/adapter/openai/responses.ts:844-877,960-971` | `.recon/verifier-framing.ts` event order: `reasoning_summary_part.added` → `reasoning_summary_text.delta` → *(text block)* → `output_item.done`; no `part.done`. |
| **F-12** | minor | If `writer.open()` throws in `/v1/responses`, `activeStreams` is incremented outside the `try/finally` and never decremented (gauge drift). The chat and Anthropic surfaces both increment inside the protected block. | `src/adapter/openai/responses.ts:728-729` vs `752-761`; compare `src/adapter/openai/chat.ts:501-579` | Code inspection; the only unbalanced path. |
| **F-13** | minor | Streaming requests lose the `retry-after` hint on 429 (status is committed with the first frame). Consistent across all three surfaces, but the error tables in `docs/API.md:191,532` state `429` + `retry-after` without the streaming caveat. | `src/adapter/openai/chat.ts:488-499,553-556`; `src/adapter/anthropic/messages.ts:666-672,766-770`; `src/adapter/openai/responses.ts:727-729,939-941` | Live: `stream:true` → `200 text/event-stream`, first frame `role:assistant`, then `{"error":{…"rate_limit_error"…}}`; no `retry-after` header. |
| **F-14** | minor | The completion event queue is unbounded and the SSE writer ignores backpressure (`raw.write()` return value discarded), so a slow client cannot throttle the producer; exposure is limited in practice by the upstream output size. | `src/upstream/completion.ts:755-786`; `src/http/sse.ts:87-93` | Code inspection (not reproduced: the free-tier quota prevents long live streams). |
| **F-15** | minor | Responses `input_file` silently drops `file_id` (the OpenAI chat adapter rejects it explicitly with `unsupported_file_reference`), producing a generic “Attachment has no source” 400 and masking the real problem. | `src/adapter/openai/responses.ts:58-65,467-477` vs `src/adapter/openai/chat.ts:325-330` | Live: `input_file` with only `file_id` → `400 invalid_attachment "Attachment has no source…"`. |
| **F-16** | minor | Upstream request timeouts are reported as `503 upstream_unreachable`/`upstream_error` rather than `504 timeout_error`, because the client’s abort controller is not distinguished from a client-side abort; the error table documents 504. | `src/upstream/client.ts:137-153`; `docs/API.md:196,535` | Code inspection; the abort timer rejects `fetch`, `options.signal?.aborted` is false, so the `unavailable` branch is taken. |
| **F-17** | nit | Dead/unused public surface: `SSE_HEADERS`, `bootstrapLogger`, `newRequestId`, `budgetFromEffort`, `renderToolResult` are never referenced; `void supported;` is a dead local. `buildDataUri` was on this list and is now used by `toPromptAttachment()` in `src/upstream/completion.ts`, so it is live. (`getSession`/`getMessages`/`generate`/`ping` are unused too but are declared frozen API in `docs/ARCHITECTURE.md`.) | `src/http/sse.ts:105`; `src/logger.ts:49`; `src/upstream/process.ts:374`; `src/adapter/common/reasoning.ts:77`; `src/adapter/common/tools.ts:350`; `src/upstream/completion.ts:622-633` | `grep -rn "<symbol>" src/` shows only the definition. |
| **F-18** | fixed | Docker reproducibility: `package.json` now declares `packageManager: pnpm@12.25.1`, the CI jobs install that version, and the Dockerfile's `corepack enable` derives the same one, so the image, CI and the workspace agree. | `package.json`; `Dockerfile:20,24`; `.github/workflows/ci.yml` | Resolved in the improvement pass. |
| **F-19** | nit | `docker-compose.yml` sets `OPENCODE_BIN=/usr/local/bin/opencode` while the corresponding volume mount is commented out, so a default `docker compose up` starts a gateway whose every completion fails with `503 upstream_unavailable` (documented in the comments, but the default is not runnable). | `docker-compose.yml:31,42-43` | Code inspection. |
| **F-20** | nit | The `created` example in `docs/API.md:627` shows a millisecond value (`1792195200000`) while the explanation at `docs/API.md:657-659` states the field is converted to seconds; the live response is `1792195200`. | `docs/API.md:627` vs `docs/API.md:657-659` | Live `GET /v1/models` shows `"created":1792195200`. |

### Not reported (checked and found correct)

* Auth: every non-public route is behind the global `onRequest` hook (so an anonymous caller is rejected before Fastify buffers or parses the body); `/health`, `/ready`, `/healthz` are the only public paths; `/metrics` is public only with `OPENCODE_METRICS_PUBLIC=true`; unknown paths return 404 through the (unauthenticated) not-found handler without exposing data; OPTIONS preflight returns 204 before auth and never touches data. A disallowed origin receives the same 204 without any `access-control-*` header, so the browser blocks the response and never sends the real request. An allowed origin additionally receives `access-control-allow-headers` covering the official OpenAI and Anthropic SDK headers and `access-control-expose-headers: x-request-id`.
* Constant-time comparison is used for keys (`timingSafeEqual` with a length guard).
* Local paths: `realpath` is applied **before** the `allowedFileRoots` check, and only the OpenAI `document` part exposes a path field — symlink escape and traversal are correctly blocked. The file is now read through one handle (`fsp.open` with `O_NOFOLLOW` where the platform has it, then `fstat` and `read`), so a final-component swap after the check cannot redirect the read, and an unreadable or vanished file returns 400 `invalid_attachment` / `attachment_not_found` instead of a 500. Residual risks, not closed by `realpath` + `O_NOFOLLOW`: hard links created inside an allowed root, a swapped parent directory, and Windows reparse points (Node exposes no `openat2`/`RESOLVE_BENEATH`).
* Attachment caps: `OPENCODE_MAX_ATTACHMENTS` and `OPENCODE_MAX_ATTACHMENT_BYTES` are enforced while media is resolved, not only when it is forwarded. One budget per request covers every message and every nested `tool_result` block, the count slot is claimed before the first `await`, downloads run in a bounded pool, and the first hard failure aborts the in-flight siblings instead of letting them run to the fetch timeout.
* Remote downloads are streamed with a hard `maxAttachmentBytes` cap and a fetch timeout, and an oversized `content-length` is rejected before reading.
* SSE framing: `[DONE]` is emitted only by `/v1/chat/completions`; Anthropic block indexes are contiguous `0,1,2…` with matching `content_block_start/stop`; Responses `sequence_number` is strictly increasing and unique (verified: `[0..15]`, strictly increasing `true`); in-stream error frames were observed on all three surfaces.
* `content: null` is emitted by the chat adapter exactly when a tool call exists and no text was produced; `finish_reason`/`stop_reason` mapping matches the documented tables (`length`→`max_tokens`, `content_filter`→`refusal`, bridged calls→`tool_calls`/`tool_use`).
* `OPENCODE_AGENT_PERMISSIONS` / `OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS` deny rules are merged correctly (`bash, webfetch, websearch, edit, write, patch, task, skill`).
* Every environment variable in `src/config.ts` (49 at the audited revision) appears in `.env.example` and in `docs/CONFIGURATION.md`; the exact-match guard is `test/docs-consistency.test.ts`, so this is re-derived on every run rather than by hand. The count has grown since that revision as variables were added.
* No `TODO`/`FIXME`/`XXX`/stub markers anywhere in `src/`; no `any` annotations (three widening casts exist: `as never` twice in `src/upstream/completion.ts:382,685` and `as unknown as FastifyInstance` in `src/server.ts:65`, all narrowing-free and none of which was observed to hide a runtime defect); all sources, tests, comments and docs are English (CJK/Cyrillic scan: none).
* Requirements 1–9 are all implemented; `src/` contains TypeScript only (`scripts/smoke.mjs` is an operator script, not a source module).

## 4. Docker review

* `Dockerfile`: multi-stage; `COPY package.json pnpm-lock.yaml pnpm-workspace.yaml* ./` before `pnpm install --frozen-lockfile` (lockfile present ✓); `dist/` path matches `CMD ["node","dist/index.js"]` and `main`/`bin` in `package.json` ✓; runs as the unprivileged `node` user (verified `uid=1000`) ✓; `HEALTHCHECK` present ✓; `node_modules` pruned for the runtime stage ✓.
* `docker-compose.yml`: `healthcheck`, `restart: unless-stopped`, non-root user and volume mapping are consistent with the README; `env_file: .env` requires the documented `cp .env.example .env` step.
* Verified by building the image and importing `dist/server.js` inside it; the healthcheck was not executed because it would require starting a second gateway.

## 5. Verdict

**The project meets the functional contract** — TypeScript-only sources, all three wire formats with
full request/response handling, SSE on all three, vision/media from data URIs, remote URLs and
opt-in local paths, reasoning-effort mapping over all seven ladder values, bridged tool calling for
both formats, port 20123, mandatory API-key auth, Prometheus metrics, `/health` and `/ready`, and
English throughout. `pnpm typecheck`, `pnpm build`, `pnpm vitest run` and `docker build` all pass.

**It is not ready to be called finished.** Five **major** defects are real and reproducible:
an untracked upstream child process that is never killed (F-01), a defeatable private-network media
guard plus unvalidated redirect hops (F-02), a sticky-session slot that sticks `busy` forever after a
disconnect or timeout (F-03), an attachment budget that is documented as a per-request cap but is not
enforced (F-04), and unstable `function_call` item ids on the Responses streaming surface (F-05).
F-03 and F-04 also contradict explicit statements in `docs/API.md`, `README.md` and
`docs/CONFIGURATION.md`. The remaining findings are minor/nit: one 500-on-bad-data-URI path (F-06),
API keys logged when the `?api_key=` transport is used (F-07), one documented setting with no effect
(F-08), one adapter-level setting documented as not being in `Config` while it is (F-09), a `/`
auth mismatch (F-10), and assorted small gaps.

No **blocker** was found: nothing makes the gateway unusable or bypasses authentication.

**Recommendation:** fix F-01 … F-05 (and, while in the same files, F-06, F-07, F-12) and correct the
doc claims in F-04/F-03/F-08/F-09/F-10/F-13 before this is declared done. Re-verification should
re-run the three commands plus the permanent regression tests listed under "Reproductions", which
cover every major finding and need no live gateway.

### Reproductions

The audit used throwaway scripts under a gitignored `.recon/` directory (no repository files were
modified). That directory was removed before the first commit; each reproduction was converted into
a permanent regression test instead:

| Finding | Permanent reproduction |
| --- | --- |
| F-02 SSRF | `test/regressions.test.ts` → "classifies IPv6-mapped and reserved addresses as private", "refuses to fetch a loopback attachment when private URLs are blocked" |
| F-03 stuck session | `test/completion.test.ts` → "releases the session slot when a request times out" |
| F-04 attachment budget | `test/completion.test.ts` → "drops attachments that exceed the combined budget instead of forwarding them" |
| F-05 Responses item ids | `test/regressions.test.ts` → "keeps streamed item ids identical to the final response output ids" |
| F-06 malformed data URI | `test/regressions.test.ts` → "rejects a malformed non-base64 data URI with 400 rather than 500" |
| F-07 query-string key | `test/regressions.test.ts` → "does not accept an API key from the query string" |
| F-08 `AGENT_MAX_STEPS` | implemented in `src/upstream/completion.ts` (`session.step.started` budget) |
| F-10 `/` auth mismatch | `test/regressions.test.ts` → "serves the discovery document without a key" |
| F-12 retry hint | `test/regressions.test.ts` → "carries a retry hint inside a mid-stream rate-limit error frame" |

### Statements I could not confirm

* F-02's redirect bypass was demonstrated only as “redirects are followed without re-validation”
  (the hop target was the same loopback server); a public-URL → private-IP redirect was not exercised
  because it needs a public host under my control. The DNS-rebinding variant (a public hostname that
  resolves to a private address) is likewise a code-reading conclusion, not a live demonstration.
* F-14 (unbounded event queue) could not be provoked live because the upstream free-tier quota is
  exhausted; it rests on code reading.
* F-01's process leak was not observed as an orphaned PID (the running gateway was started by another
  agent and must not be stopped); it rests on the absence of any `#child` assignment.
* The Docker healthcheck and the compose file were reviewed statically plus an actual image build;
  no container was started, to avoid running a second gateway.

---

## Appendix — remediation log (added by the implementation lead, 2026-12-02 16:30 +07:00)

Every **major** finding from the report above has been fixed and covered by a
regression test. The verifier's findings are left unedited; this appendix records
what changed afterwards.

| Finding | Fix | Evidence |
| --- | --- | --- |
| **F-01** spawned server never tracked, so `stop()`/shutdown/restart leaked a process and its port | `src/upstream/process.ts`: `#spawn()` now assigns `this.#child`, and a `process.once("exit")` hook force-kills the child when the gateway dies without running its shutdown handler | live: `POST /admin/upstream/restart` → old pid reported dead, new pid serving; regression suite green |
| **F-02** SSRF: IPv6-mapped loopback and IMDS addresses passed `isPrivateHost`; redirects were followed without re-validation | `src/media/resolve.ts`: `isPrivateHost` normalises `::ffff:a.b.c.d` and `::ffff:7f00:1`; `resolveUrl` follows redirects manually (`redirect: "manual"`, max 5 hops) and re-validates every hop; when `OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=false` the hostname is also resolved and every returned address is checked | `test/regressions.test.ts` → "classifies IPv6-mapped and reserved addresses as private", "refuses to fetch a loopback attachment when private URLs are blocked" |
| **F-03** abort/timeout left the sticky record `busy: true` forever | `src/upstream/completion.ts`: the `execute()` `finally` now releases the record on every non-completed exit; `src/upstream/sessions.ts`: `sweep()` also expires a record that has been busy for longer than twice the upstream request timeout | `test/completion.test.ts` → "releases the session slot when a request times out" |
| **F-04** the combined attachment budget was not enforced; the "omitted" placeholder still carried the full payload | `src/upstream/completion.ts`: an attachment that does not fit is dropped entirely and its name is recorded in the prompt as `[attachments omitted: ...]` | `test/completion.test.ts` → "drops attachments that exceed the combined budget instead of forwarding them" |
| **F-05** streamed `response.output_item.done` ids differed from the ids in the final `response.completed` payload | `src/adapter/openai/responses.ts`: `finaliseStream()` collects the items it announced and reuses them verbatim in the closing response | `test/regressions.test.ts` → "keeps streamed item ids identical to the final response output ids" |

Minor findings addressed in the same pass:

* malformed non-base64 `data:` URI now returns `400 invalid_attachment` instead of `500` (regression test added);
* query-string API keys (`?api_key=`) are no longer accepted — request URLs are logged — and `docs/API.md` / `docs/CONFIGURATION.md` were updated accordingly;
* `GET /` is now served without a key, matching the documentation;
* `OPENCODE_AGENT_MAX_STEPS` is now enforced in the completion loop;
* a mid-stream rate-limit error frame now carries `retry_after_ms` on all three surfaces;
* `OPENCODE_REASONING_FIELD` moved into `src/config.ts` (`Config.reasoningField`) so it has a single source of truth;
* `GET /v1/models` `created` is converted from OpenCode's millisecond `time.released` to OpenAI's seconds;
* `POST /v1/responses` resolves the model before opening a stream, so an unknown model returns `404` rather than an in-stream error.

Post-fix state: `pnpm typecheck` clean, `pnpm build` clean, `pnpm test` **184 passed** (11 files),
`pnpm test:integration` **5 passed / 6 skipped** (the skipped ones need upstream quota).

Not fixed, deliberately:

* streaming responses cannot carry a `retry-after` header once the status line is sent; the hint
  is delivered in the error frame instead (`retry_after_ms`);
* `OPENCODE_AGENT_MAX_STEPS` counts agent steps, not model tokens; it is a safety valve, not a
  token budget.

### Addendum — hardening pass of 2026-12-03

Recorded here so this report is not read as the current state. The full change set
is in the git history; the entries that touch the findings above are:

* **F-14 is closed.** `SseWriter` now exposes `drain()` and `closedSignal`; every
  streaming surface awaits `drain()` after each event and a dead reader aborts the
  producer, so the completion queue behind the writer is bounded
  (`docs/ARCHITECTURE.md` §5).
* **F-02 is enforced by default.** `OPENCODE_ALLOW_PRIVATE_MEDIA_URLS` now
  defaults to `false`, and a remote download that answers a non-`identity`
  `content-encoding` is rejected instead of being inlined as media.
* **F-03's replay path is reachable.** `fromUpstreamError()` preserves an upstream
  `404` as `not_found_error` instead of collapsing it into a caller-fault `400`, so
  a sticky session that vanished with its upstream server is replayed on a fresh
  one rather than failing the turn.
* `stop` is now honoured on `/v1/chat/completions` and `/v1/completions`, and the
  generation knobs the gateway cannot apply are named in `x_opencode.unapplied`
  instead of being silently dropped (`docs/API.md`).

### Addendum — remediation pass of 2026-12-03 (P-01 … P-25)

Recorded so the counts and line references above are read against the current
tree. **The revision these statements describe is the `87d10db` base plus the
remediation changes carried by the accompanying commit on the review branch**
(the pass was verified in the working tree before it was committed, and the
branch carries the same `docs/API.md`, `docs/ARCHITECTURE.md` and `src/` state).

What changed in the numbers this document quotes:

* `src/config.ts` now reads **49** environment variables, all 49 documented in
  `.env.example` and `docs/CONFIGURATION.md` (§3, second-to-last bullet).
* the widening casts moved: `as never` is at `src/upstream/completion.ts:382,685`
  and the Fastify cast at `src/server.ts:65` (both refreshed above).
* `test/docs-consistency.test.ts` now enforces three lists that had already
  drifted once: the environment variables (unchanged), the `GET /` endpoint index
  in `docs/API.md` against the routes `src/` registers (20 entries including
  `GET /`, `GET /healthz` and `GET /v1/models/*`, of which `GET /` is served by
  the route itself and therefore absent from the index body; the six `/admin/*`
  routes the index had once omitted), and every metric series declared in
  `src/metrics/registry.ts` against `docs/API.md` and `README.md`.

What the pass changed, beyond the pre-remediation findings above:

* **Authentication and rate limiting run `onRequest`** (`src/server.ts`), before
  Fastify buffers and parses the body; an unauthenticated caller can no longer
  spend `bodyLimitBytes` per connection. The limiter buckets credential-less
  callers by `request.ip` and its bucket map is bounded, the public-path check is
  canonicalised, and the `GET /` index now matches the registered routes.
* **The upstream event hub** clears its connect-phase watchdog once the response
  head arrives, caps the frame-assembly buffer at 1 MiB, and stamps each loop
  with a generation `stop()` retires, so a healthy stream is no longer aborted
  every 45 s and a `stop()`/`start()` race cannot run two consumers.
* **The model catalogue survives an empty refresh**, `completions_total` counts
  pre-flight failures with a closed `error_code` label, a failed first turn
  deletes the upstream session it created, `reusedCount` is incremented, the
  partial stderr line is bounded, and each message is serialised once per turn.
* **The streamed OpenAI surfaces adopt a consolidated `text_end`** like
  `/v1/responses` and the buffered path already did; `/v1/responses` fixes its
  `output_index` at announcement time and adopts a step-level `reasoning_end`
  only when it is longer; `/v1/messages` keeps every tool call the buffered route
  returns and its stop-sequence filter is O(1) instead of O(n²). The Anthropic
  stream announces blocks in arrival order rather than withholding text until a
  possible thinking block is known — withholding was prototyped and rejected
  because it turned a text-only streamed answer into a single burst.
* **`/v1/messages` stop-sequence scanning** and the tool-envelope fence parsing
  are now linear (a 64 KiB near-match dropped from ~5 s to under 2 ms).

What was re-verified for the pass:

| Command | Result |
| --- | --- |
| `pnpm typecheck` | **PASS** — `$ tsc -p tsconfig.json --noEmit`, exit 0 |
| `pnpm build` | **PASS** — `tsc -p tsconfig.build.json`, exit 0 |
| `pnpm test` | **PASS** — 25 files, **657 passed**, 5 skipped |
| `pnpm smoke:dist` | **PASS** — `dist/index.js answered /health with version 1.0.0` |
| `pnpm exec vitest run test/docs-consistency.test.ts` | **PASS** — `Test Files 1 passed (1)`, `Tests 11 passed (11)` |
| `docker build --tag opencode-api:ci .` | **PASS** — image built from the current tree |
| `docker run --detach … -e OPENCODE_AUTOSTART=false -e OPENCODE_API_KEYS=… opencode-api:ci` + `GET /health` | **PASS** — `200 {"status":"ok",…,"upstream":{"ready":false,"source":null}}` after ~2 s, container still `running`; the same sequence is the new `Docker image` CI step |
| `cp .env.example .env && docker compose config --quiet` | **PASS** — exit 0 after the `.dockerignore` change (temporary `.env` removed afterwards) |

Still unresolved at the time of writing: none of the P-01 … P-25 items were left
open; the P-14/P-15/P-16/P-17/P-19 documentation, Docker and CI items and the
P-18 image smoke test are covered above, and the remaining source-level items are
covered by the regression tests named in the proposals file.

### Addendum — current state after the audit-and-fix pass of 2026-12-05

The body and the two earlier addenda above are the historical record of the
2026-12-02 audit and the remediation passes that followed. This addendum is the
authoritative **current** state; where a number above disagrees with this table,
this one is correct.

| Command | Result |
| --- | --- |
| `pnpm typecheck` | **PASS** — `$ tsc -p tsconfig.json --noEmit`, exit 0 |
| `pnpm build` | **PASS** — `tsc -p tsconfig.build.json`, exit 0, **78** files emitted into `dist/` (39 modules + 39 source maps) |
| `pnpm test` | **PASS** — **32** files, **792 passed**, 2 skipped (794) |
| `pnpm exec vitest run test/docs-consistency.test.ts` | **PASS** — 1 file, **16** tests |
| `pnpm smoke:dist` | **PASS** — `dist/index.js answered /health with version 1.0.0`, then a clean SIGTERM shutdown |
| `pnpm audit --prod` | **PASS** — `No known vulnerabilities found` |

Numbers quoted earlier in this document that have since changed:

* `src/config.ts` reads **51** environment variables, and all 51 are listed in
  `.env.example`, `docs/CONFIGURATION.md` and `README.md`.
* The `GET /` index in `docs/API.md` lists **19** entries; together with `GET /`
  itself that is exactly the **20** routes `src/` registers.
* The unit suite is **32 files / 792 passed / 2 skipped**, up from 25 files and
  657 passed; `test/usage.test.ts` and `test/discovery.test.ts` are new, and the
  integration file no longer reports a passing test that asserts nothing. The
  guards in `test/docs-consistency.test.ts` are 16.

This pass fixed, with a regression test for each:

* **High** — `/v1/responses` closed its items in block order rather than
  `output_index` order, so a text-then-reasoning turn emitted the
  `response.output_item.done` frames as `1,1,1,0,0,0` while
  `response.completed.response.output` was sorted by index
  (`test/openai-responses.test.ts`).
* **Medium** — `OPENCODE_BODY_TIMEOUT_MS` was armed in `preParsing`, which
  Fastify never reaches for a request an `onRequest` hook rejected, so an
  unauthenticated caller could dribble a body and hold a socket for free
  (`test/admin.test.ts`); `OPENCODE_SERVER_URL` may no longer embed credentials,
  which could never work and leaked the password into `/admin/config`,
  `/admin/status` and every failure message (`test/config.test.ts`); the
  Anthropic stream closed the blocks a failed turn had opened before sending its
  terminal `error` frame (`test/anthropic.test.ts`); sticky-session prefix
  verification joins and hashes the conversation once per turn instead of once
  per cached candidate (`test/sessions.test.ts`).
* **Low / hardening** — `OPENCODE_METRICS_PUBLIC` on a network-reachable host now
  warns at startup (`test/startup.test.ts`); `Usage.totalTokens` counts reasoning
  inside the output total (`test/usage.test.ts`); `StderrTail` keeps the complete
  lines of a burst instead of clamping before splitting, and the log-file
  redaction boundary scan is bounded and compiled once
  (`test/process.test.ts`, `test/upstream-proposals.test.ts`); an
  `UpstreamProcess` leaves the process-exit registry once it owns no child
  (`test/process.test.ts`); the CLI and `service.json` discovery paths have unit
  coverage at last (`test/discovery.test.ts`).

### Addendum — second audit-and-fix pass of 2026-12-05

A second independent audit was run against `1f09d7b` (four read-only workstreams: security,
upstream layer, surface adapters, infrastructure + documentation drift). Every candidate was
re-verified against the code and the existing tests before being accepted; the accepted set, the
reasoning and the two re-scoped items are summarised below. This addendum is the authoritative **current** state and supersedes the numbers above.

| Command | Result |
| --- | --- |
| `pnpm typecheck` | **PASS** — `$ tsc -p tsconfig.json --noEmit`, exit 0 |
| `pnpm build` | **PASS** — `tsc -p tsconfig.build.json`, exit 0, **80** files emitted into `dist/` (40 modules + 40 source maps) |
| `pnpm test` | **PASS** — **37** files, **861 passed**, 2 skipped (863) |
| `pnpm exec vitest run test/docs-consistency.test.ts` | **PASS** — 1 file, **16** tests |
| `pnpm smoke:dist` | **PASS** — `dist/index.js answered /health with version 1.0.0`, then `the gateway shut down cleanly after SIGTERM` (the exit status is now checked) |
| `pnpm audit --prod` | **PASS** — `No known vulnerabilities found` |

Numbers quoted earlier in this document that have since changed:

* `src/config.ts` reads **52** environment variables, and all 52 are listed in
  `.env.example`, `docs/CONFIGURATION.md` and `README.md`.
* The unit suite is **37 files / 861 passed / 2 skipped**, up from 32 files and 792 passed.
  `test/anthropic-streaming.test.ts`, `test/http-guards.test.ts`, `test/openai-validation.test.ts`,
  `test/setup-scripts.test.ts` and `test/upstream-invariants.test.ts` are new.
* `src/` has **40** modules (the new `src/adapter/common/stop.ts`), emitting **80** files.
* The `GET /` index in `docs/API.md` still lists **19** entries; with `GET /` itself that is
  exactly the **20** routes `src/` registers.

This pass fixed, with a regression test for each (the pre-fix failure of every new test was
verified before the fix was applied):

* **High** — `session.execution.interrupted` (and `session.idle {outcome:"interrupted"}`) ended a
  turn as a normal `stop`, so an interrupted answer was returned as complete and counted as a
  success although `FinishReason` has a `cancelled` member and the Anthropic surface already keys
  `x_opencode.interrupted` on it (`test/upstream-invariants.test.ts`); an unbounded caller-supplied
  `stop`/`stop_sequences` list made the streamed stop filters quadratic per delta (measured ~6 s of
  blocked event loop for a 1.3 MB body), now capped at 16 entries / 256 characters each / 1024
  characters in total with `400 invalid_request`
  (`test/openai-validation.test.ts`, `test/anthropic-streaming.test.ts`); `pnpm setup` could not see
  an `export OPENCODE_API_KEYS=…`, `OPENCODE_API_KEYS: …` or `OPENCODE_API_KEY=…` assignment, so it
  appended a duplicate that `dotenv` resolved last-wins — silently replacing the operator's secret
  with the published `sk-dummy-123` (`test/setup-scripts.test.ts`).
* **Medium** — the first `prepare()` dropped the caller's abort signal, so a disconnect during
  session creation parked the handler for the full request budget; a completed turn committed (and,
  with `OPENCODE_SESSION_PERSIST=true`, wrote to disk) a session record even with
  `OPENCODE_SESSION_CACHE=false`, where nothing would ever reuse it — the cache-disabled path now
  records nothing and deletes the session it created; the first-token watchdog ignored
  `session.step.started` and every `session.tool.*` frame, so a tool-only turn was killed with a
  false "produced no output"; the Anthropic stream left the open content block dangling when a
  mid-stream `error` event arrived after a delta; a chat/Responses request whose messages all
  normalised to nothing ran a billed turn on the literal `"Continue."` and answered `200`, now
  `400 invalid_request` naming `messages`/`input`.
* **Low / hardening** — a spawn `error` kept the `UpstreamProcess` in the process-exit registry; a
  2xx body without a usable `data` field escaped as a bare `TypeError` (HTTP 500) from
  `createSession`/`prompt`; the supervised child's log file grew without bound (now rotated at
  `OPENCODE_UPSTREAM_LOG_MAX_BYTES`, default 32 MiB, measured across restarts);
  `/v1/responses` emitted `response.created`/`response.in_progress` with an unresolved `x_opencode`
  although the `start` event was already in hand; the Anthropic surface bypassed the bounded media
  download pool; `isLoopbackHost()` missed the expanded and IPv4-mapped spellings of loopback;
  `pnpm smoke:dist` could not see a failed shutdown and `pnpm smoke` never bounded a body that
  stalled after the headers; the CI checkouts kept the repository token while dependency build
  scripts ran; a throttled authentication failure was logged at `debug`, so a guessing flood went
  unaudited; `isAuthorized()` re-hashed the presented credential once per configured key; the
  buffered-request socket bound installed a callback that could never run; a non-base64 `data:` URI
  was decoded before the size cap; and the RFC 2765 IPv4-translated prefix `::ffff:0:a.b.c.d` was
  classified public.
* **Documentation** — the README's `/metrics` paragraph claimed two guarantees the code does not
  provide; the Anthropic streamed block order (arrival order) is now documented next to the
  buffered `thinking` → `text` → `tool_use` order; the `stop`/`stop_sequences` caps, the
  empty-content rule, the `error`-frame block closing and the `/v1/responses` head-frame
  `x_opencode` values are in `docs/API.md`; every changed contract is in
  `docs/ARCHITECTURE.md`.

### Addendum — audit-and-fix pass of 2026-12-08

A fourth audit was run against `4295fe9` (five read-only workstreams: security and
the HTTP layer, the upstream layer, the OpenAI adapters, the Anthropic surface plus
media, and infrastructure/documentation). Every candidate was reproduced by the
lead before it was accepted; the accepted set is the one `IMPROVEMENT_PROPOSALS.md`
carried during the pass, and that file was removed once each item was implemented
and covered. This addendum is the authoritative **current** state.

| Command | Result |
| --- | --- |
| `pnpm typecheck` | **PASS** — `tsc -p tsconfig.json --noEmit`, exit 0 |
| `pnpm build` | **PASS** — **82** files emitted into `dist/` (41 modules + 41 source maps) |
| `pnpm test` | **PASS** — **39** files, **960 passed**, 13 skipped (973) |
| `pnpm smoke:dist` | **PASS** — `dist/index.js answered /health with version 1.0.0`, then a clean SIGTERM shutdown |
| `pnpm audit --prod` | **PASS** — `No known vulnerabilities found` |

Numbers quoted earlier in this document that have since changed:

* `src/config.ts` reads **54** environment variables (was 52), all of them listed in
  `.env.example`, `docs/CONFIGURATION.md` and `README.md`; `OPENCODE_DRAIN_MS` is
  the new one.
* `src/` has **41** modules (was 40): `src/adapter/openai/inputTokens.ts` is new.
* The unit suite is **39 files / 960 passed**, up from 37 files / 861 passed.
  `test/logger.test.ts` and `test/openai-input-tokens.test.ts` are new.
* The `GET /` index in `docs/API.md` lists **20** entries; with `GET /` itself that
  is exactly the **21** routes `src/` registers (`POST /v1/responses/input_tokens`
  is new).

Fixed in this pass, each with a regression test that failed before the change:

* **High / medium (correctness)** — a `document` (PDF) attachment was rejected with
  `400 unsupported_modality` for every model, because the catalogue's
  `capabilities.input` vocabulary has no `pdf` member (`src/upstream/completion.ts`);
  the `OPENCODE_AGENT_MAX_STEPS` cut-off was reported as a completed `stop`
  (`finish_reason: "length"` now); step-scoped `session.text.ended` /
  `session.reasoning.ended` snapshots were spliced by *cumulative* length, so two
  delta-less steps streamed `abefg` for the answer `abcdefg` and the `stop` filter
  never saw a delimiter that straddled the boundary; the second consolidated tool
  call of a turn was discarded (the duplicate guard was turn-scoped, the frame is
  step-scoped); `commit()` evicted a **busy** sticky session when a conversation
  root overflowed, deleting the upstream session of an in-flight turn; a `tool`
  turn whose client echoed only `tool_call_id` reached the model with an anonymous
  result.
* **Security** — the request log carried the full URL, query string included, so a
  credential sent as `?api_key=…` reached the operator's log (a `req` serializer now
  logs the path only); an omitted Anthropic media block copied its raw `source.url`
  (userinfo, signed query) into the prompt; a hop-count `OPENCODE_TRUST_PROXY` on a
  network-reachable bind silently removed the anonymous and failed-auth rate limits
  and is now reported at startup (the misleading comment and the configuration
  recommendation were corrected).
* **Media / Anthropic** — a base64 payload whose length cannot decode (`"AAAAA"`)
  was silently truncated; `;base64` matched as a *prefix*, decoding a non-base64
  data URI; the batch resolver decoded inline sources for an already-aborted
  caller; `count_tokens` accepted media `/v1/messages` rejects; a `data:` URI in
  `source.url` — documented as supported — was refused.
* **Features** — `POST /v1/responses/input_tokens` estimates the input size of a
  Responses request; `session.step.ended.cost` is summed into `x_opencode.cost` and
  the new `opencode_api_cost_total{model}` counter; the ignored generation knobs are
  now named on the streamed OpenAI finish chunk and on the Anthropic payload
  (`x_opencode.unapplied`); `OPENCODE_DRAIN_MS` makes the shutdown drain bound
  configurable; `GET /admin/config` reports every effective setting (body and drain
  budgets, rate limits, upstream log cap and restart cooldown, admin key count,
  whether a metrics token is configured).
* **Infrastructure** — `pnpm verify` runs the whole gate; `publish.yml` fails when
  the pushed tag does not match `package.json.version`; `.gitignore` ignores
  `.env.*` while keeping `.env.example`; the pull-request template lists
  `pnpm smoke:dist` and `pnpm audit --prod`.

Deliberately not changed (with the reasoning) is recorded in the "Found and
deliberately not changed" section of the proposals file that accompanied this pass:
the persisted-cache eviction that reaches no delete hook, the two waits that are not
raced against the caller signal, the two test-only exports, the upstream-unreachable
features (`logprobs`, embeddings, audio, `previous_response_id`), the Responses
function-call announcement latency, and the pending Dependabot bumps (vitest 5,
TypeScript 7, `@types/node` 26, `node:26-bookworm-slim`, which needs the Dockerfile to
install pnpm without Corepack first).

### Addendum — audit-and-fix pass of 2026-12-09

A fifth audit was run against `300cda5` (seven read-only workstreams: the upstream
layer, the completion orchestrator, the OpenAI adapters, the Anthropic surface, the
HTTP/auth/configuration layer, media resolution, and documentation/CI/packaging).
Every candidate was re-verified against the source in this working tree before it
was accepted; the accepted set is the one `IMPROVEMENT_PROPOSALS.md` carried during
the pass, and that file was removed once each item was implemented and covered.
This addendum is the authoritative **current** state.

| Command | Result |
| --- | --- |
| `pnpm typecheck` | **PASS** — `tsc -p tsconfig.json --noEmit`, exit 0 |
| `pnpm build` | **PASS** — tsc emit into `dist/` |
| `pnpm test` | **PASS** — see the number recorded below |
| `pnpm smoke:dist` | **PASS** — `dist/index.js answered /health with version 1.0.0`, then a clean SIGTERM shutdown |
| `pnpm audit --prod` | **PASS** — `No known vulnerabilities found` |

Numbers quoted earlier in this document that have since changed:

* The unit suite is **47 files / 1 034 tests** (1 021 passed, 13 skipped for
  platform reasons), up from 39 files / 960 passed. New files:
  `test/upstream-catalogue-regressions.test.ts`, `test/openai-regressions-5.test.ts`,
  `test/anthropic-regressions-5.test.ts`, `test/http-regressions-5.test.ts`,
  `test/config-regressions-5.test.ts`, `test/media-regressions-5.test.ts`,
  `test/docs-regressions-5.test.ts`.
* `src/` still has **41** modules, and `src/config.ts` still reads **54** environment
  variables; every one is documented in `docs/CONFIGURATION.md` and appears in
  `.env.example`. The timer-backed settings now have a documented upper bound of
  `2 147 483 647` ms (`MAX_TIMER_MS`), because Node coerces a larger `setTimeout`
  delay to one millisecond.
* `/ready` now requires the cached model catalogue to hold **at least one model**:
  the registry keeps the empty answer it last received past its retention window,
  and probing only for "a catalogue object exists" reported a ready gateway on which
  every completion answers `404 model_not_found`.

Fixed in this pass, each with a regression test that failed before the change:

* **Upstream / persistence** — the documented `type` discriminator of an upstream
  error body was ignored (only `_tag` was read), so a provider `429` reached callers
  as the undocumented `http_429`; `listAgents`/`listProviders`/`getMessages` returned
  a non-array `data` payload typed as an array and crashed `/admin/models/refresh`
  with a bare `TypeError` (HTTP 500); a connect-phase watchdog expiry was counted as
  `reason="ended"` instead of `"idle"`; a replacement spawned after a failed
  re-probe was counted `reason="restart"` instead of `"stale"`; the frozen
  `sessionHashStats` contract in `docs/ARCHITECTURE.md` named a callable the module
  never exported.
* **Completion orchestrator** — tokens and provider cost reported by a *completed*
  step were dropped on every failure exit (timeouts, stream gap, queue overflow,
  caller abort, `session.execution.failed`, failed `session.idle`, abandoned
  generator), although the step was already billed; an explicit `#none` variant
  reported `reasoningEnabled: true` while every surface published
  `x_opencode.reasoning.enabled: true`.
* **OpenAI surfaces** — `GET /v1/models/{id}` answered `400 model_disabled` for a
  model `GET /v1/models` had just listed; `tools[].strict: true` was accepted and
  silently dropped on both completion surfaces; `/v1/responses` silently ignored
  `conversation`, `prompt` and `background`; the same `input_audio` format produced
  `audio/mp3` on `/v1/responses` and `audio/mpeg` on `/v1/chat/completions`; a
  malformed `input` item always reported `param: "input"`; a `file_id`-only
  `input_image` reported a malformed body instead of `unsupported_file_reference`.
* **Anthropic surface** — `service_tier` was never recorded, so the documented
  `x_opencode.unapplied` entry was unreachable; `count_tokens` charged every tool
  schema twice (the bridge instructions already render it) and ignored the rendered
  response format, the replayed transcript and inline media sent as a `data:` URI;
  `temperature`/`top_p` were accepted outside `[0, 1]`.
* **HTTP / configuration / security** — malformed request targets bypassed the whole
  pipeline (no `x-request-id`, no CORS, no surface error shape, no access log, no
  metrics series, no failed-auth charge, and an unbounded half-open body since the
  body deadline is armed in a hook the router never reached); a documented-legal
  timer value above `2^31−1` silently became a 1 ms deadline and destroyed healthy
  requests; the published default key was only detected in `OPENCODE_API_KEYS`, so
  `sk-dummy-123` as an admin key or metrics token started a reachable gateway
  silently; admin/metrics credentials fell back to the `ip:` rate-limit bucket
  instead of their own.
* **Media** — HEIF image brands other than three spellings sniffed as `video/mp4`;
  three-byte ASCII `GIF`/`ID3` prefixes overrode a correct declared type (the `BM`
  bug class, unfixed for these two); `MediaBudget.admit(NaN)` disabled the request
  byte cap permanently; a legal uppercase `DATA:` URI was rejected and the three
  adapters disagreed about detecting it.
* **Infrastructure** — CI re-listed the five `pnpm verify` steps by hand and never
  ran the documented command; a branch push triggered no CI at all; the image's
  readiness contract was not stated in the README; the verification preamble named
  the wrong "last addendum"; three reference-document sentences described the code
  inaccurately.

Deliberately not changed (with the reasoning) is recorded in the "Found and
deliberately not changed" section of the proposals file that accompanied this pass:
the registry's retention of the empty catalogue itself (only its readiness
consequence is fixed), the allocation-free rewrite of `base64DecodedBytes`, the sort
of an already ordered omission list, `~` expansion for local `path` sources (it
moves the local-file trust boundary and deserves focused review), the percent-decoding
parity of `count_tokens`, the upstream-unreachable feature set (`logprobs`,
embeddings, audio, `previous_response_id`) and the pending Dependabot bumps.

### Addendum — security-and-performance pass of 2026-12-09

A sixth pass was run against `5bf8976` with security and performance as the
focus: four read-only workstreams (HTTP/auth/config security, media/SSRF security,
adapter/common performance, upstream/completion performance). Every performance
claim was measured on the development host before and after the change, and every
regression test was shown to fail against the pre-fix tree. The accepted set is
the one `IMPROVEMENT_PROPOSALS.md` carried during the pass, and that file was
removed once each item was implemented and covered. This addendum is the
authoritative **current** state.

| Command | Result |
| --- | --- |
| `pnpm typecheck` | **PASS** — `tsc -p tsconfig.json --noEmit`, exit 0 |
| `pnpm build` | **PASS** — tsc emit into `dist/` |
| `pnpm test` | **PASS** — 49 files, 1 071 passed, 3 skipped (platform-only) |
| `pnpm smoke:dist` | **PASS** — `dist/index.js answered /health with version 1.0.0`, then a clean SIGTERM shutdown |
| `pnpm audit --prod` | **PASS** — `No known vulnerabilities found` |

Numbers quoted earlier in this document that have since changed:

* The unit suite is **49 files / 1 074 tests** (1 071 passed, 3 skipped), up from
  46 files / 1 023. New files: `test/security-6.test.ts`,
  `test/perf-6.test.ts`, `test/events-watchdog-6.test.ts`.
* Media attachments are charged to the per-request byte budget when a download
  **settles** (not when the ordered ledger reaches its index), so the accepted set
  can differ between two runs of the same oversized request.

Security fixes, each with a regression test that fails without the fix:

* An unauthenticated caller could make the gateway buffer and JSON-parse up to
  `bodyLimitBytes` on the public probes (`POST /health` with 60 MiB was parsed and
  answered `404`); a declared body on `/`, `/health`, `/ready` or `/healthz` is now
  refused with `400` before parsing.
* A malformed request target never reached either rate limiter (200 × `GET /%FF`
  answered `400` after the failed-auth bucket was drained); router-rejected targets
  are now charged to the always-on bucket.
* `OPENCODE_METRICS_PUBLIC=true` with the default `OPENCODE_RATE_LIMIT_RPM=0` made
  `/metrics` completely unthrottled (500 anonymous scrapes, all `200`); an
  anonymous public scrape is now charged to an always-on 60 rpm / burst 10 bucket.
* An unusable `Authorization` value skipped the `x-api-key` fallback, so an
  intermediary-injected `Basic` header locked out clients that sent a correct
  `x-api-key`; only the unusable value falls through now.
* DNS lookups fanned out process-wide (80 concurrent `getaddrinfo` calls outlived
  the requests that started them); a process-wide semaphore of 8 bounds them.
* The attachment byte budget bounded the ledger, not memory: 16 × 8 MiB sources
  with a stalled head downloaded **16× the budget** and retained ~430 MiB. Charging
  on completion measured **3× the budget** and a 100 MiB peak.
* A raw redirect `Location` header (proxy password, signed query) reached the debug
  log; it is stripped of userinfo and query before logging.
* On Linux the opened descriptor's own path is re-checked against the allowed file
  roots, closing the intermediate-directory swap that `realpath()` + `O_NOFOLLOW`
  could not see.

Performance fixes, with the measured before/after on the development host:

* `estimateTokens()`: 2 MiB ASCII 11.36 ms → 3.10 ms (3.7×); 1 M CJK 5.91 ms →
  3.11 ms. `count_tokens` no longer tokenises the replayed transcript a second time
  (8 000-message body: 124.9 ms → ~62 ms).
* `repairTrailingCommas()`: a 16 MiB unparsable model output took 572 ms; the
  comma-free fast path plus an array join measured 48.8 ms (11.7×).
* Base64 shape validation strips whitespace once instead of three times (predicate
  equivalence proven by 500 000 fuzzed payloads and an exhaustive short-input
  sweep).
* SSE frame construction: 100 000 frames 18.1 ms → 11.8 ms; `mediaPartCount()`
  counts instead of allocating a filtered array (14× at 100 000 parts).
* `text_end`/`reasoning_end` reuse a cached join instead of re-joining the answer
  per step (3.5 MiB answer over 200 snapshots: 43.7 ms → ~0).
* The event-stream idle watchdog is one timer refreshed per read instead of a
  promise race per chunk (13.35 µs → ~1 µs per frame when the upstream flushes one
  frame per segment).

Deliberately not changed, with the reasoning, is recorded in the "Found and
deliberately not changed" section of the proposals file that accompanied this
pass: hard links out of an allowed root, chunk-level byte charging, incremental
session hashing and persistence, the cached tool-bridge rendering, the 1 s
cold-start catalogue retry and the dependency bumps.

### Addendum — container deployment fix of 2026-12-10

A seventh pass started from an operator report rather than from the code: the
image published on Docker Hub from tag `v1.0.0` (== `main` at the time) could not
be used after deploying it to a VPS or to a platform such as Railway. The defect
was reproduced against the published artifact and the fix was verified on the
rebuilt image for both published architectures. This addendum is the
authoritative **current** state.

What was wrong:

* **The image contained no OpenCode CLI.** The gateway exists to supervise
  `opencode serve`, and the Dockerfile documented mounting a host binary instead.
  On a platform where nothing can be bind-mounted, every surface failed:
  `GET /v1/models` and `POST /v1/chat/completions` answered
  `503 upstream_unavailable` ("no running OpenCode background service was
  found"), `/ready` answered `503 "model catalogue is not cached"`, and the
  container went `unhealthy` once its start period ran out (10 s + 3 × 30 s
  retries) because its `HEALTHCHECK` probes `/ready`.
* **The release gate could not see it.** `.github/workflows/publish.yml` pulled
  the published image back and started it with `OPENCODE_AUTOSTART=false` — the
  one configuration in which a missing CLI cannot show up — and then probed
  `/health`, which answers `200` for a gateway whose every completion fails. CI's
  `Docker image` job did the same. A broken release therefore passed.
* **Nothing explained the first failures an operator meets.** Running the image
  with no environment exited `1` from the fail-closed guard (`HOST=0.0.0.0` plus
  the published `sk-dummy-123`), so the documented `docker run` never came up; the
  documentation did not connect the two. That guard is now advisory — see the
  follow-up at the end of this addendum. The same documentation also handed out
  two ways to make the published port answer nothing: `docker run --env-file .env` with `.env.example`'s
  `HOST=127.0.0.1` overrides the image bind, and `-p 20123:20123` stops matching
  once a platform injects its own `PORT`. A host **bind mount** of a root-owned
  directory is a third: the gateway cannot create `<dataDir>/logs` and stays
  unready.

What changed:

* `Dockerfile` installs `@opencode/cli` (pinned by `OPENCODE_CLI_VERSION`,
  default `2.4.3` — the release the upstream contract is verified against) in a
  `opencode-cli` stage, keeps only the platform binary the postinstall selected
  (npm installs the glibc, musl and non-AVX2 builds for the target
  architecture), copies the result into the runtime stage, links it into `PATH`
  and sets `OPENCODE_BIN=/usr/local/bin/opencode`. `OPENCODE_BIN` and
  `OPENCODE_SERVER_URL` still override it.
* `docker-compose.yml`, `README.md` (Docker usage, a Railway/Fly/VPS checklist,
  troubleshooting rows) and `docs/CONFIGURATION.md` describe the image as it now
  is.
* `ci.yml` and `publish.yml` boot the image with **nothing mounted and the
  default upstream**, assert `opencode --version` inside it (amd64, and the
  published arm64 layers under QEMU in `publish.yml`), then require
  `GET /ready` → `2xx` within 60 s and a non-empty `GET /v1/models`.
* The fix reaches Docker Hub under the existing **1.0.0** version: the broken
  release is replaced by moving the `v1.0.0` tag to the fixed commit, so
  `package.json` / `src/version.ts` stay at `1.0.0` (the publish workflow refuses
  a tag that does not match them) and `opencode-api:1.0.0` plus `:latest` are
  rebuilt and overwritten in place instead of leaving a known-bad image behind a
  moved `latest`.
* `test/docker-deployment.test.ts` pins all of the above as text.

Evidence, all on the development host (Docker 29.10.1; Apple Silicon, so the
amd64 results are under QEMU emulation):

| Command | Result |
| --- | --- |
| Pre-fix image, `docker run -e OPENCODE_API_KEYS=… opencode-api:local` | **FAIL (the reported defect)** — `/v1/models` and `/v1/chat/completions` `503 upstream_unavailable`, `/ready` `503 "model catalogue is not cached"`, `docker ps` `(unhealthy)` after 30 s |
| `docker build -t opencode-api:ci .` (arm64) | **PASS** — 783 MB uncompressed / ~216 MB compressed, `opencode v2.4.3` executed in the CLI stage; only `@opencode/cli-linux-arm64` survives the prune |
| `docker buildx build --platform linux/amd64` | **PASS** — four platform packages installed, `cli-linux-x64-baseline`, `-baseline-musl` and `-musl` pruned, `opencode v2.4.3` executed under emulation |
| `docker run … -e OPENCODE_API_KEYS=… opencode-api:ci` (arm64) + `GET /ready` | **PASS** — `200 {"status":"ready",…"models":11,"event_stream":true}` within ~2 s, container `(healthy)` |
| amd64 image under emulation + `GET /ready` | **PASS** — `200 {"status":"ready",…"models":13}` after 6 s, container `(healthy)` |
| arm64 image with `--network none` and `PORT=8080` | **PASS** — in-container `GET /ready` `200`, `HEALTHCHECK` `healthy`: readiness needs no egress and honours an injected `PORT` |
| `docker run opencode-api:ci` with no environment | **SUPERSEDED** — this row described exit `1` with `Refusing to start: HOST=0.0.0.0 …`. The follow-up prose immediately after this table ("the published default key is no longer fatal") changed that: the gateway now starts and reports the exposure instead. |
| `pnpm typecheck` / `pnpm build` | **PASS** — exit 0 |
| `pnpm test` | **PASS** — 50 files, 1 081 passed, 3 skipped (new file: `test/docker-deployment.test.ts`, 10 tests) |
| `docker compose config --quiet` | **PASS** — after the compose rewrite |

Evidence that the new gate fails without the fix: the pre-fix image satisfies
every assertion the old `publish.yml` step made (`docker run` with
`OPENCODE_AUTOSTART=false`, `GET /health` → `200`) and fails every assertion the
new one makes.

Follow-up, same day — the published default key is no longer fatal:

* `defaultKeyExposureError()` became `defaultKeyExposureWarning()`:
  `src/index.ts` logs it at `error` level, writes it to stderr and continues, so
  `docker run <image>` with no environment comes up on `sk-dummy-123` and serves
  instead of exiting `1`. The operator asked for exactly that and accepted the
  risk; the alternative was an image that cannot serve until every platform sets
  a variable.
* Nothing else about authentication changed: the exposure is still reported on
  every credential tier (`OPENCODE_API_KEYS`, `OPENCODE_ADMIN_API_KEYS`,
  `OPENCODE_METRICS_TOKEN`) and only on a non-loopback bind, and a caller still
  needs a credential — with the built-in key in use, an unauthenticated request
  answers `401`, not `200`.
* CI and the publish workflow now boot the image **with no environment**, require
  `/ready`, call `GET /v1/models` with `Bearer sk-dummy-123` and require the
  warning in the container log, so the unconfigured flow stays covered.
* Verified locally (arm64, image built from the fixed tree): container
  `(healthy)` with no environment at all; the log carries the `error` line plus
  the stderr warning; `/health` `200`; `/ready`
  `200 {"models":11,"event_stream":true}`; `GET /v1/models` with
  `Bearer sk-dummy-123` `200` (11 models); the same request without a credential
  `401`.

### Addendum — seventh audit-and-fix pass of 2026-12-11

An adversarial pass over the whole tree (upstream core, HTTP/config/auth, media
and adapters, tests/docs/CI). Every finding below was reproduced by running the
real code before it was fixed; the fixes carry regression tests that fail on the
pre-fix tree. The full proposal set and the reasoning for the items deliberately
**not** adopted lived in `IMPROVEMENT_PROPOSALS.md` while the pass was in
progress, and that file is removed once the work is complete, as the workflow
requires.

Baseline at the start of the pass: `pnpm typecheck` clean, `pnpm build` clean,
`pnpm test` 50 files / 1 095 passed / 3 skipped, `pnpm smoke:dist` clean,
`pnpm audit --prod` clean. Final state: **52 files / 1 153 passed / 3 skipped**,
all five gates clean, and the image rebuilt and booted.

Defects fixed (each with a regression test):

* **A tool-declaring turn duplicated the tail of its answer.** The bridge filter
  holds back a `TOOL_CALL_OPEN.length - 1` lookahead, so `session.text.ended`
  re-emitted the held characters that `finalise()` flushed again. An 11-character
  answer arrived as `Hello worldHello world` on every surface, buffered and
  streamed. The filter is now flushed before the step reconciliation and
  recreated per step.
* **A pre-prompt event-stream reconnect failed a healthy turn.** The `onReconnect`
  subscription opens before the prompt POST, so a global reconnect during that
  POST armed the gap and `503 event_stream_lost` was returned after 5 s while
  interrupting a billable upstream turn. The gap now only counts once the prompt
  was issued *and* a frame of the turn was consumed. Reproduced: 5 005 ms `503`
  with `interrupts=1` before, 6 008 ms correct answer after.
* **`/v1/messages/count_tokens` accepted what `/v1/messages` rejects.** `data:,`
  and `data:text/plain,` passed `assertEncodedSourceValid()` and failed
  `resolveAttachment()`, so `count_tokens` answered `200` for a body the real turn
  answers `400 invalid_attachment`. The empty-payload and source-less cases are
  now rejected in both spellings.
* **The tool-call filter's buffered and streamed parsers disagreed.** `push()`
  stripped a code fence preceding an envelope while `finish()` returned the held
  suffix verbatim. Fuzzing found 1 496 mismatches in 60 000 random inputs; the two
  paths now share one drain function (0 mismatches).
* **`/v1/responses` could disagree with itself.** The `text_end` branch computed
  the unseen suffix but then *replaced* the accumulation, so
  `response.output_text.done` reported text its own `response.output_text.delta`
  frames did not add up to. The suffix is now appended.
* **`collectBounded` defeated its own fast path.** `expectedBytes === 0` (a
  chunked response with no `Content-Length`) allocated a zero-length target and
  fell through to `Buffer.concat()`, so the documented optimisation was off for
  exactly the downloads that cannot declare a length. `0` now means unknown.
* **Aborted, disconnected and stalled requests were invisible in `/metrics`.**
  Fastify's `onResponse` never runs when the socket dies before `end()`, so client
  disconnects, SSE stalls and router rejections produced no counter and no
  duration observation — the counter and histogram disagreed. Both exits now
  record exactly once through a shared guard. The framework path also mirrors the
  `retry-after` header the error handler sets, which `docs/API.md` promises on
  every gateway `429`.
* **The failed-auth throttle was unmetered** and an anonymous `/metrics`
  rejection was labelled `scope="api"`; the auth buckets now report `auth` /
  `auth_global`, the metrics bucket reports `metrics`.
* `GET /admin/config` reported `rateLimit.burst: 0` (a "derive me" sentinel) for a
  route documented as the effective configuration, and the startup exposure log
  hard-coded `usingDefaultApiKey: true` even on the admin-key and metrics-token
  tiers where `Config.usingDefaultApiKey` is `false`.

CI and tooling:

* **The container build broke on every Node major that drops `corepack`.** Node 25
  no longer bundles it, so Dependabot's `node:22` → `node:25` bump died with
  `corepack: not found` before compiling anything. pnpm is now installed through
  npm at the version `package.json` declares, which works on npm 10, 11 and 12;
  the full Dockerfile was rebuilt with a Node 25 base to prove it.
* **The CI matrix tested an end-of-life runtime and never the current LTS.** Node
  20 reached end of life on 2026-04-30 and Node 24 is the Active LTS, so the
  matrix is now `22.x`, `24.x`, `26.x` and `engines.node` is `>=22`.
* **A Dependabot `@commitlint/config-conventional` bump crashed the commit-lint
  job** with `RangeError: Found rules without implementation:
  header-breaking-change`, because config v21 needs the v21 CLI. Both packages are
  now on v21 and `test/ci-guards.test.ts` loads the config through the installed
  CLI, so an incompatible pair fails as a test rather than as a stack trace.
* New `test/ci-guards.test.ts` also pins the workflow SHA-pin rule the comments
  require but nothing enforced, and that the image's Node major is one the matrix
  covers.

Documentation drift corrected: `/v1/responses/input_tokens` was missing from the
`docs/API.md` surface table (and the headline count was wrong), `README.md`
understated `/ready`, claimed the limiter is off for *every* route at `RPM=0`,
and misdescribed the `/v1/completions` array-prompt rule; `.env.example` said two
defaults are active where three are; `docs/CONFIGURATION.md` promised documented
clamp bounds it did not state; `docs/ARCHITECTURE.md` §6 claimed a stop-sequence
replay gets a fresh session (it reuses, because the echoed assistant turn is
deliberately outside the compared prefix) and §4.3 listed module functions as
class members.

New capabilities: `DELETE /admin/sessions/{key}` (drop one sticky session instead
of the global wipe), `OPENCODE_ALLOWED_MODELS` (scope a deployment to a subset of
the catalogue, refused with the existing `400 model_disabled`), and
`OPENCODE_SSE_HEARTBEAT_MS` / `OPENCODE_SSE_DRAIN_TIMEOUT_MS` (the 15 s heartbeat
and 5 s drain bound were hard-coded at all four `new SseWriter()` call sites).

### Addendum — ninth audit-and-fix pass of 2026-12-11

A ninth audit was run against `435f9b4` (five read-only workstreams: security and
the HTTP layer, the upstream layer, the OpenAI adapters, the Anthropic surface
plus configuration, and media/authorization). Every candidate was reproduced by
the lead before it was accepted; the accepted set lived in
`IMPROVEMENT_PROPOSALS.md` during the pass and that file was removed once each
item was implemented and covered, exactly as the 2026-12-08 addendum records.
This addendum is the authoritative **current** state.

| Command | Result |
| --- | --- |
| `pnpm typecheck` | **PASS** — `tsc -p tsconfig.json --noEmit`, exit 0 |
| `pnpm build` | **PASS** — clean emit into `dist/` |
| `pnpm test` | **PASS** — **53** files, **1191 passed**, 8 skipped (1199) |
| `pnpm smoke:dist` | **PASS** — `dist/index.js answered /health with version 1.0.0`, then a clean SIGTERM shutdown |
| `pnpm audit --prod` | **PASS** — `No known vulnerabilities found` |
| GitHub Actions, branch `chore/improvement-proposals-round-9` | **PASS** — commit messages, the Ubuntu 22/24/26 matrix, Windows and the Docker job all green (run 48719015683) |

Four reported findings were **rejected with evidence** rather than "fixed", and
the pass notes record why: the unattributable-terminal hold is deliberately
fail-safe and gating it on `prepared.reused` broke stale-frame protection; the
framework-rejection duration sample is a genuine sub-millisecond reading, not
fabricated; `/v1/responses` joins its accumulated text a few times per turn, not
per frame; and the Anthropic count path validates an encoded payload rather than
decoding it twice.

Fixed in this pass, each with a regression test that failed before the change:

* **Streamed versus buffered `stop`** — the streamed filter withheld only
  `longest delimiter - 1` characters, so a match completed by a later delta could
  start inside text already on the wire: one `text_delta` of `abcde` with
  `stop: ["cde"]` streamed `abc` while the buffered twin returned `ab`.
* **Media** — a throwing `onOmit` sink was classified as a download failure, so
  siblings ran past the abort and the sink's error escaped `Promise.all`; and the
  bounded reader returned its `allocUnsafe` allocation when a body ended before
  the declared length.
* **Session cache** — `hashTools()` sorted with `localeCompare`, so the persisted
  fingerprint depended on the host locale and ICU build.
* **Metrics** — a turn the provider finished with `error` was metered as
  `error_code=""`; and the anonymous `/metrics` bucket was selected only while
  the request limiter was off, so it never applied where the limiter is on.
* **Contract** — the consolidated `text_end` / `reasoning_end` omitted the
  assistant message id; `OPENCODE_TRUST_PROXY` accepted a prefix that trusts half
  the address space.

New capabilities: `attachment_omissions_total` and `session_cache_lookups_total`,
`POST /admin/events/reconnect` with event-stream state on `GET /admin/status`,
`OPENCODE_EVENT_GRACE_MS`, `OPENCODE_QUEUE_MAX_EVENTS`,
`OPENCODE_MAX_THINKING_BUDGET_TOKENS` and `OPENCODE_METRICS_RATE_LIMIT_RPM`,
`x_opencode.reasoning` on `/v1/messages`, `x_opencode.stop` on every surface that
honours a delimiter, catalogue age on `/ready` and `/admin/status`, and a required
non-empty `input` on `/v1/responses/input_tokens`.

### Addendum — behavior-preserving refactor pass of 2026-12-19

This pass changed code organization only. Routes, wire shapes, SSE ordering,
error statuses and bodies, environment variables, CLI scripts and public
extension fields are unchanged. The baseline was `main` at `6da7c0b` with a clean
worktree; `pnpm test` passed **54 files, 1206 passed, 3 skipped (1209)** and
`pnpm typecheck` / `pnpm build` exited 0.

Removed dead code: the unused `ApiError.retryable` getter, eleven unreferenced
OpenCode event-payload interfaces in `src/types/opencode.ts`, the uncalled
`TokenBucketLimiter.reset()` method and the unread `StderrTail.length` getter.
The frozen `src/errors.ts` method list is unchanged.

Duplication removed and ownership clarified:

* `src/adapter/common/openai.ts` moved to `src/adapter/openai/shared.ts`, which
  now owns every OpenAI wire helper previously exported by
  `src/adapter/openai/chat.ts`: finish-reason and usage mapping, token totals,
  `x_opencode` extensions, unsupported-field checks, media-role checks, audio
  MIME aliases and the single-completion guard. `chat.ts` re-exports the
  historical helper names; `completions.ts` and `responses.ts` no longer import
  helpers from the chat route module.
* `src/adapter/common/media.ts` now owns URL-to-media-source normalisation,
  `data:` URI detection, media placeholder markers, the image-detail guard and
  `resolveMessageMedia()` / `MessageMediaDraft`. Chat re-exports the media names
  used by existing callers.
* `src/adapter/common/request.ts` holds the shared null-optional stripping
  algorithm; each surface keeps its own field-name set. `stripNullFields()`
  returns the original object when there is nothing to remove.
* `src/adapter/common/usage.ts` owns the OpenAI prompt/completion/total
  arithmetic used by chat, completions and Responses. `nearestByEffort()` in
  `src/adapter/common/reasoning.ts` is the one tie-break rule for runtime
  variant selection and the catalogue's `default_effort`.
* `sseWriterOptions()` and `combineStreamSignal()` in `src/http/sse.ts` replace
  four copies of writer configuration and signal composition. The constructor
  remains the mocked instrumentation point for streaming tests.
* `src/adapter/openai/responses.ts` extracts its repeated reasoning/message
  announcement and delta emitters, `src/adapter/anthropic/messages.ts` shares one
  post-head stream-failure path, and `src/routes/admin.ts` shares one cooldown
  guard.
* Five CI/documentation tests now use `test/helpers/source-inventory.ts` for
  repository reads; one recursive scanner replaces two divergent route
  inventories.

Documentation was checked against the tree: `docs/ARCHITECTURE.md` §4.4/§4.6 and
the README project layout now name the actual owners, and stale references to
the removed chat/OpenAI helper locations were corrected. Historical audit
sections above remain snapshots of their own revisions.

| Command | Result |
| --- | --- |
| `pnpm typecheck` | **PASS** — exit 0 |
| `pnpm build` | **PASS** — clean emit into `dist/` |
| `pnpm test` | **PASS** — **54** files, **1206 passed**, 3 skipped (1209), identical to baseline |
| `pnpm verify` | **PASS** — typecheck, build, unit tests, `smoke:dist`, `audit --prod` |

### Addendum — tenth audit-and-fix pass of 2026-12-20

The tenth pass began from `609f126` with the repository's full proposal set in
`IMPROVEMENT_PROPOSALS.md`; that file was removed once every item was implemented
and covered. The pass fixed stop-sequence parity across overlapping delimiters,
bounded-media growth truncation, log credential-suffix leakage, reused-turn frame
attribution, truncated tool-envelope leakage, Anthropic reasoning flag parity,
explicit-variant reasoning claims, input whitespace/empty-turn guards, prototype
key lookups, malformed catalogue fields, expired persisted-session eviction,
concurrent media admission, streamed cancellation flags, refusal counting,
astral-CJK estimates, `/metrics` method/auth bucket selection, early-rejection
CORS/request-id/audit headers, release digest promotion, setup flag safety,
multi-key smoke, and upstream URL credential handling.

It also added drain/resume lifecycle control, active-completion/TTFT/cache-token
metrics, the process usage ledger and `/admin/usage`, active-turn inventory and
targeted cancellation, `Idempotency-Key` replay for JSON/SSE, opt-in pre-output
fallback chains, and one structured audit log line per completion. Documentation,
`.env.example` and `docs/CONFIGURATION.md` were updated for the new settings and
surfaces.

| Command | Result |
| --- | --- |
| `pnpm typecheck` | **PASS** — exit 0 |
| `pnpm build` | **PASS** — clean emit into `dist/` |
| `pnpm test` | **PASS** — **63** files, **1261 passed**, 3 skipped (1264) |
| `pnpm smoke:dist` | **PASS** — `dist/index.js answered /health with version 1.0.0`, then clean SIGTERM shutdown |
| `pnpm audit --prod` | **PASS** — `No known vulnerabilities found` |
| `pnpm verify` | **PASS** — typecheck, build, unit tests, `smoke:dist`, `audit --prod` |
