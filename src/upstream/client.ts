/**
 * Thin, typed HTTP client for the OpenCode server API.
 */
import type { Config } from "../config.js";
import { ApiError, fromUpstreamError } from "../errors.js";
import type { Logger } from "../logger.js";
import type { Metrics } from "../metrics/registry.js";
import { isRecord } from "../util.js";
import type {
  OpencodeAgentInfo,
  OpencodeEnvelope,
  OpencodeListEnvelope,
  OpencodeMessage,
  OpencodeModelInfo,
  OpencodePromptFileAttachment,
  OpencodePromptRequest,
  OpencodeProviderInfo,
  OpencodeSessionCreateRequest,
  OpencodeSessionInfo,
  OpencodeStructuredError,
  OpencodeTokenUsage,
} from "../types/opencode.js";
import { authHeaders, type UpstreamEndpoint, type UpstreamProcess } from "./process.js";

export interface RequestOptions {
  method?: "GET" | "POST" | "PATCH" | "PUT" | "DELETE";
  body?: unknown;
  query?: Record<string, string | number | undefined | null>;
  timeoutMs?: number;
  signal?: AbortSignal;
  /** Metric label describing the logical operation. */
  operation: string;
  /**
   * Void operations (`interrupt`, `deleteSession`) never read the payload, so an
   * empty `204`/`205`/`200` answer is success rather than malformed JSON.
   */
  allowEmptyBody?: boolean;
}

/**
 * Catalogue and probe calls must not inherit the turn budget (600 s by default):
 * a hung upstream would block `/v1/models`, `/ready`, the startup warm-up and
 * every `ModelRegistry.resolve()` for minutes.
 */
const CATALOGUE_TIMEOUT_MS = 10_000;

/** Longest `Retry-After` hint honoured from a proxy header. */
const MAX_RETRY_AFTER_MS = 24 * 60 * 60 * 1_000;

export interface OpencodeClientOptions {
  /** Override the catalogue budget; tests use a small value instead of waiting 10 s. */
  catalogueTimeoutMs?: number;
}

interface UpstreamErrorEnvelope {
  _tag?: string;
  /**
   * Error discriminator, in the spelling `docs/ARCHITECTURE.md` §2.5 documents.
   *
   * The upstream has used both `_tag` and `type` for the same field; reading only
   * `_tag` made a documented `{"type":"provider.free-limit", …}` fall through to
   * the `http_429` placeholder, so `fromUpstreamError()`'s type-driven branches
   * were unreachable from the HTTP path.
   */
  type?: string;
  message?: string;
  field?: string;
  status?: number;
  retryAfterMs?: number;
}

function buildUrl(base: string, path: string, query: RequestOptions["query"]): string {
  const url = new URL(base + path);
  if (query) {
    for (const [key, value] of Object.entries(query)) {
      if (value === undefined || value === null) continue;
      url.searchParams.set(key, String(value));
    }
  }
  return url.toString();
}

export class OpencodeClient {
  readonly #process: UpstreamProcess;
  readonly #log: Logger;
  readonly #metrics: Metrics;
  readonly #config: Config;
  readonly #catalogueTimeoutMs: number;

  constructor(
    upstream: UpstreamProcess,
    config: Config,
    log: Logger,
    metrics: Metrics,
    options: OpencodeClientOptions = {},
  ) {
    this.#process = upstream;
    this.#config = config;
    this.#log = log;
    this.#metrics = metrics;
    this.#catalogueTimeoutMs = options.catalogueTimeoutMs ?? CATALOGUE_TIMEOUT_MS;
  }

  get config(): Config {
    return this.#config;
  }

  async endpoint(): Promise<UpstreamEndpoint> {
    return this.#process.resolve();
  }

  /** Perform a JSON request against the OpenCode API. */
  async request<T>(path: string, options: RequestOptions): Promise<T> {
    const endpoint = await this.#process.resolve();
    const url = buildUrl(endpoint.url, path, options.query);
    const method = options.method ?? "GET";
    const timeoutMs = options.timeoutMs ?? this.#config.upstreamRequestTimeoutMs;

    const controller = new AbortController();
    const timer = setTimeout(() => {
      // The controller's own state is the timeout marker: it is observable by
      // `controller.signal.aborted` after the body read fails, which a separate
      // boolean could not distinguish from a caller-driven abort.
      controller.abort(new Error("upstream timeout"));
    }, timeoutMs);
    // `AbortSignal.any()` instead of a listener on `options.signal`: a caller
    // signal that aborted while `resolve()` was pending never emits another
    // "abort" event, so a listener attached after the fact would miss it, while
    // the composed signal is already aborted when `fetch()` observes it. It also
    // covers the synchronous window between the check below and `fetch()`.
    const signal =
      options.signal === undefined ? controller.signal : AbortSignal.any([controller.signal, options.signal]);

    const startedAt = process.hrtime.bigint();
    let outcome = "success";

    try {
      // A caller that disconnected while `resolve()` was still cold-starting or
      // re-probing the child must not reach the upstream at all: `prompt()` would
      // otherwise run a real, billed turn nobody is left to read. This is checked
      // before `fetch()`, so the request is never issued.
      if (options.signal?.aborted === true) {
        outcome = "aborted";
        throw abortError(options.signal);
      }

      const response = await fetch(url, {
        method,
        headers: {
          ...authHeaders(endpoint.password),
          ...(options.body === undefined ? {} : { "content-type": "application/json" }),
          accept: "application/json",
        },
        body: options.body === undefined ? undefined : JSON.stringify(options.body),
        signal,
      });

      if (response.status === 401) {
        outcome = "unauthorized";
        // Release the body before throwing: undici keeps the socket until the
        // body is consumed or cancelled, so every rejected call leaked one
        // unread body and descriptor.
        await response.body?.cancel().catch(() => undefined);
        this.#process.markStale("OpenCode rejected the gateway credentials.", endpoint.generation);
        throw ApiError.unavailable(
          "OpenCode rejected the gateway credentials. Restart the gateway or re-run `opencode serve`.",
          { code: "upstream_unauthorized" },
        );
      }

      let text: string;
      try {
        text = await readBoundedResponseText(response, this.#config.maxUpstreamResponseBytes);
      } catch (error) {
        outcome = "invalid_json";
        throw error;
      }

      if (!response.ok) {
        outcome = `http_${response.status}`;
        const parsed = validatedErrorEnvelope(safeParse<unknown>(text));
        const headerRetryAfterMs = parseRetryAfterHeader(response.headers.get("retry-after"));
        throw fromUpstreamError({
          type: parsed.type ?? `http_${response.status}`,
          message: parsed.message ?? (text.slice(0, 500) || response.statusText),
          status: response.status,
          // Bounded to the same 500 characters as the message: the whole body
          // used to be retained on the error for the rest of the request.
          response: { body: text.slice(0, 500) },
          // The provider's structured hint wins over the proxy header.
          ...(parsed.retryAfterMs !== undefined
            ? { retryAfterMs: parsed.retryAfterMs }
            : headerRetryAfterMs !== undefined
              ? { retryAfterMs: headerRetryAfterMs }
              : {}),
        });
      }

      if (options.allowEmptyBody === true) {
        // A void operation has nothing to validate: `204 No Content`, `205 Reset
        // Content` and an empty `200` are all a successful acknowledgement.
        if (response.status === 204 || response.status === 205 || text.length === 0) return undefined as T;
        return safeParse<unknown>(text) as T;
      }

      const parsed: unknown = safeParse<unknown>(text);

      // A 2xx body must be the `{ data: ... }` envelope every caller dereferences.
      // An empty body used to return `undefined`, and `JSON.parse` also accepts a
      // literal `null`, a bare string/number and an array, so all of them reached
      // `response.data` as a bare `TypeError` — an HTTP 500 outside the ApiError
      // taxonomy — instead of an upstream failure. A syntax error already took
      // this branch and keeps its outcome.
      if (text.length === 0 || parsed === undefined || !isRecord(parsed)) {
        outcome = "invalid_json";
        throw ApiError.unavailable("OpenCode returned a malformed JSON response.", {
          code: "upstream_invalid_json",
          upstreamStatus: response.status,
          upstreamBody: text.slice(0, 500),
        });
      }
      return parsed as T;
    } catch (error) {
      if (error instanceof ApiError) {
        this.#metrics.upstreamRequests.inc({ operation: options.operation, outcome });
        throw error;
      }
      const reason = error instanceof Error ? error.message : String(error);
      // The two aborts are not interchangeable. `controller` is armed by this
      // client's own deadline and stays armed while the body is read, so it — not
      // the caller's signal — is the authoritative timeout marker. Reading the
      // caller's signal first reported our own deadline as a client disconnect
      // whenever the two raced, and a caller that disconnected mid-body reached
      // the `markStale()` branch below because undici's `AbortError` is not an
      // `ApiError`: the shared child was killed for one caller's disconnect,
      // which `docs/ARCHITECTURE.md` §4.3 reserves for a network error or a 401.
      const timedOutByUs = controller.signal.aborted;
      const abortedByCaller = !timedOutByUs && options.signal?.aborted === true;
      outcome = timedOutByUs ? "timeout" : abortedByCaller ? "aborted" : "network_error";
      this.#metrics.upstreamRequests.inc({ operation: options.operation, outcome });
      this.#log.debug({ err: reason, operation: options.operation, outcome }, "upstream request failed");
      if (timedOutByUs) {
        // The abort came from this client's own timer, not from the caller, so
        // this is a gateway timeout (504), not an unreachable upstream (503).
        // A timeout only means the endpoint must be re-verified: killing the
        // shared child would fail every in-flight turn of every caller, so the
        // child survives unless its re-probe stops answering.
        this.#process.reprobe(`Upstream request timed out: ${reason}`, endpoint.generation);
        throw ApiError.timeout(`OpenCode did not answer within ${timeoutMs} ms.`, {
          code: "upstream_timeout",
          cause: error,
        });
      }
      if (abortedByCaller) {
        // The caller went away: no upstream failure to act on, so the endpoint is
        // left untouched and the turn is reported as the 499 the surfaces expect.
        const reason = options.signal?.reason;
        if (reason instanceof ApiError && reason.code === "request_cancelled") throw reason;
        throw new ApiError(499, "timeout_error", "Client closed the request.", { cause: error });
      }
      this.#process.markStale(`Upstream request failed: ${reason}`, endpoint.generation);
      throw ApiError.unavailable(`Could not reach the OpenCode server: ${reason}`, {
        code: "upstream_unreachable",
        cause: error,
      });
    } finally {
      clearTimeout(timer);
      // Observed exactly once for every outcome: success, HTTP error, timeout,
      // network error and abort.
      duration(this.#metrics, options.operation, startedAt);
      if (outcome === "success") {
        this.#metrics.upstreamRequests.inc({ operation: options.operation, outcome });
      }
    }
  }

  async listModels(): Promise<OpencodeModelInfo[]> {
    const response = await this.request<OpencodeListEnvelope<OpencodeModelInfo> & { location?: unknown }>(
      "/api/model",
      { operation: "model.list", timeoutMs: this.#catalogueTimeoutMs },
    );
    const data = response.data;
    if (!Array.isArray(data)) return [];
    // A malformed entry used to survive into the catalogue, where a media request
    // dereferenced `capabilities.input` and escaped as a bare `TypeError` — an
    // HTTP 500 outside the `ApiError` taxonomy. Entries the gateway cannot use
    // are dropped here; `ModelRegistry` never caches an empty catalogue, so an
    // all-malformed answer is retried rather than served.
    return data.filter(isUsableModelInfo).map(normaliseModelInfo);
  }

  async listProviders(): Promise<OpencodeProviderInfo[]> {
    const response = await this.request<OpencodeListEnvelope<OpencodeProviderInfo>>("/api/provider", {
      operation: "provider.list",
      timeoutMs: this.#catalogueTimeoutMs,
    });
    return requireDataList<OpencodeProviderInfo>(response);
  }

  async listAgents(): Promise<OpencodeAgentInfo[]> {
    const response = await this.request<OpencodeListEnvelope<OpencodeAgentInfo>>("/api/agent", {
      operation: "agent.list",
      timeoutMs: this.#catalogueTimeoutMs,
    });
    return requireDataList<OpencodeAgentInfo>(response);
  }

  async createSession(
    payload: OpencodeSessionCreateRequest,
    options: { signal?: AbortSignal } = {},
  ): Promise<OpencodeSessionInfo> {
    const response = await this.request<OpencodeEnvelope<OpencodeSessionInfo>>("/api/session", {
      method: "POST",
      body: payload,
      operation: "session.create",
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    });
    return requireDataId<OpencodeSessionInfo>(response, "a session");
  }

  async getSession(sessionId: string): Promise<OpencodeSessionInfo> {
    const response = await this.request<OpencodeEnvelope<OpencodeSessionInfo>>(
      `/api/session/${encodeURIComponent(sessionId)}`,
      { operation: "session.get" },
    );
    return requireData<OpencodeSessionInfo>(response);
  }

  async getMessages(
    sessionId: string,
    options: { signal?: AbortSignal; timeoutMs?: number } = {},
  ): Promise<OpencodeMessage[]> {
    const response = await this.request<OpencodeListEnvelope<OpencodeMessage>>(
      `/api/session/${encodeURIComponent(sessionId)}/message`,
      {
        operation: "session.messages",
        ...(options.timeoutMs === undefined ? {} : { timeoutMs: options.timeoutMs }),
        ...(options.signal === undefined ? {} : { signal: options.signal }),
      },
    );
    return requireDataList<OpencodeMessage>(response);
  }

  async prompt(
    sessionId: string,
    text: string,
    files: OpencodePromptFileAttachment[] = [],
    options: { signal?: AbortSignal } = {},
  ): Promise<{ id: string }> {
    const payload: OpencodePromptRequest = { text };
    if (files.length > 0) payload.files = files;
    const response = await this.request<OpencodeEnvelope<{ id: string }>>(
      `/api/session/${encodeURIComponent(sessionId)}/prompt`,
      {
        method: "POST",
        body: payload,
        operation: "session.prompt",
        ...(options.signal === undefined ? {} : { signal: options.signal }),
      },
    );
    return requireDataId<{ id: string }>(response, "a prompt acknowledgement");
  }

  async interrupt(sessionId: string): Promise<void> {
    await this.request<unknown>(`/api/session/${encodeURIComponent(sessionId)}/interrupt`, {
      method: "POST",
      body: {},
      operation: "session.interrupt",
      timeoutMs: 15_000,
      allowEmptyBody: true,
    });
  }

  async deleteSession(sessionId: string): Promise<void> {
    // No `requireData()`: this method never dereferences the payload — the
    // documented contract is only that the upstream accepted the DELETE — and
    // the exact success shape of `/api/session/{id}` with `DELETE` is not part of
    // the verified protocol surface (a plain JSON object satisfies `request()`),
    // so demanding a `data` field could fail a delete that actually succeeded.
    await this.request<OpencodeEnvelope<unknown>>(`/api/session/${encodeURIComponent(sessionId)}`, {
      method: "DELETE",
      operation: "session.delete",
      timeoutMs: 15_000,
      allowEmptyBody: true,
    });
  }

  /**
   * Single-shot generation that bypasses the agent loop.
   *
   * Available as an escape hatch; no request path uses it today (`count_tokens`
   * reports an estimate instead, see `docs/ARCHITECTURE.md` §2.3).
   */
  async generate(
    sessionId: string,
    prompt: string,
    options: { timeoutMs?: number; signal?: AbortSignal } = {},
  ): Promise<{ text: string; tokens?: OpencodeTokenUsage; cost?: number }> {
    const response = await this.request<
      OpencodeEnvelope<{ text: string; tokens?: OpencodeTokenUsage; cost?: number }>
    >(`/api/session/${encodeURIComponent(sessionId)}/generate`, {
      method: "POST",
      body: { prompt },
      operation: "session.generate",
      ...(options.timeoutMs === undefined ? {} : { timeoutMs: options.timeoutMs }),
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    });
    return response.data;
  }

  /** Cheap reachability probe used by `/ready`. */
  async ping(): Promise<boolean> {
    try {
      await this.request<unknown>("/api/model", { operation: "ping", timeoutMs: 5_000 });
      return true;
    } catch {
      return false;
    }
  }
}

function safeParse<T>(text: string): T | undefined {
  try {
    return JSON.parse(text) as T;
  } catch {
    return undefined;
  }
}

interface ValidatedErrorEnvelope {
  type?: string;
  message?: string;
  retryAfterMs?: number;
}

/**
 * Validate the fields of an upstream error body before they reach
 * `fromUpstreamError()`.
 *
 * Upstream is trusted for its status code, not for the shape of its JSON. A
 * truthy non-string `message` reached `fromUpstreamError()`, where `.trim()`
 * threw a `TypeError`; the client caught it as a network failure and SIGKILLed
 * the shared upstream child. Only strings and a finite positive `retryAfterMs`
 * are forwarded here.
 */
function validatedErrorEnvelope(parsed: unknown): ValidatedErrorEnvelope {
  if (!isRecord(parsed)) return {};
  const envelope = parsed as UpstreamErrorEnvelope & Record<string, unknown>;
  const type =
    typeof envelope._tag === "string" && envelope._tag.length > 0
      ? envelope._tag
      : typeof envelope.type === "string" && envelope.type.length > 0
        ? envelope.type
        : undefined;
  const message = typeof envelope.message === "string" ? envelope.message : undefined;
  const retryAfterMs =
    typeof envelope.retryAfterMs === "number" &&
    Number.isFinite(envelope.retryAfterMs) &&
    envelope.retryAfterMs > 0
      ? envelope.retryAfterMs
      : undefined;
  return {
    ...(type === undefined ? {} : { type }),
    ...(message === undefined ? {} : { message }),
    ...(retryAfterMs === undefined ? {} : { retryAfterMs }),
  };
}

/**
 * Read a standard `Retry-After` header: delta-seconds or an HTTP-date, bounded
 * to a day and ignored when malformed or already expired.
 */
function parseRetryAfterHeader(value: string | null, now = Date.now()): number | undefined {
  if (value === null) return undefined;
  const trimmed = value.trim();
  if (trimmed.length === 0) return undefined;
  if (/^\d+$/.test(trimmed)) {
    const seconds = Number(trimmed);
    if (!Number.isFinite(seconds) || seconds <= 0) return undefined;
    return Math.min(seconds * 1_000, MAX_RETRY_AFTER_MS);
  }
  const date = Date.parse(trimmed);
  if (!Number.isFinite(date)) return undefined;
  const delta = date - now;
  if (delta <= 0) return undefined;
  return Math.min(delta, MAX_RETRY_AFTER_MS);
}

/**
 * Read one upstream JSON response under a hard byte bound.
 *
 * A misbehaving server or proxy can otherwise stream an arbitrarily large body
 * into `response.text()` and exhaust the gateway heap before validation runs.
 */
async function readBoundedResponseText(response: Response, maxBytes: number): Promise<string> {
  const declared = Number(response.headers.get("content-length") ?? "");
  if (Number.isFinite(declared) && declared > maxBytes) {
    await response.body?.cancel().catch(() => undefined);
    throw ApiError.unavailable(`OpenCode returned a response larger than the ${maxBytes}-byte limit.`, {
      code: "upstream_invalid_json",
      upstreamStatus: response.status,
    });
  }
  if (!response.body) return "";
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) break;
      total += chunk.value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => undefined);
        throw ApiError.unavailable(`OpenCode returned a response larger than the ${maxBytes}-byte limit.`, {
          code: "upstream_invalid_json",
          upstreamStatus: response.status,
        });
      }
      chunks.push(chunk.value);
    }
  } finally {
    reader.releaseLock();
  }
  return Buffer.concat(chunks.map((chunk) => Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)), total).toString(
    "utf8",
  );
}

/** True when a catalogue answer entry has the fields every surface reads. */
function isUsableModelInfo(value: unknown): value is OpencodeModelInfo {
  if (!isRecord(value)) return false;
  for (const key of ["id", "modelID", "providerID"]) {
    if (typeof value[key] !== "string" || value[key].length === 0) return false;
  }
  const capabilities = value["capabilities"];
  if (!isRecord(capabilities)) return false;
  return Array.isArray(capabilities["input"]) && Array.isArray(capabilities["output"]);
}

/**
 * Normalise the optional fields the gateway dereferences.
 *
 * Upstream is trusted for the core shape, but a malformed optional field (a
 * `variants: [null]` entry, a missing `name`, a non-string capability entry)
 * used to escape as a `TypeError` and turn the whole catalogue into HTTP 500.
 */
function normaliseModelInfo(info: OpencodeModelInfo): OpencodeModelInfo {
  const record = info as unknown as Record<string, unknown>;
  const capabilities = record["capabilities"] as Record<string, unknown>;
  const input = (capabilities["input"] as unknown[]).filter((entry): entry is string => typeof entry === "string");
  const output = (capabilities["output"] as unknown[]).filter((entry): entry is string => typeof entry === "string");
  const rawVariants = Array.isArray(record["variants"]) ? (record["variants"] as unknown[]) : [];
  const variants = rawVariants.filter(
    (variant): variant is OpencodeModelInfo["variants"][number] =>
      isRecord(variant) && typeof variant["id"] === "string" && variant["id"].length > 0,
  );
  return {
    ...info,
    name: typeof record["name"] === "string" && record["name"].length > 0 ? record["name"] : info.id,
    variants,
    capabilities: {
      ...(capabilities as unknown as OpencodeModelInfo["capabilities"]),
      tools: capabilities["tools"] === true,
      input,
      output,
    },
  };
}

/**
 * Read the `{ data: object }` field of a 2xx envelope.
 *
 * `request()` only proves that the body is a JSON object: `JSON.parse` accepts
 * `null`, a bare string/number and an array, and `{}` / `{"data":null}` pass it
 * too. Every caller of this helper dereferences `data`, which used to escape as a
 * bare `TypeError` — an HTTP 500 outside the `ApiError` taxonomy — instead of the
 * upstream failure it is.
 */
function requireData<T extends object>(response: { data?: unknown }): T {
  const data = response.data;
  if (typeof data !== "object" || data === null || Array.isArray(data)) {
    throw ApiError.unavailable("OpenCode returned a malformed JSON response.", {
      code: "upstream_invalid_json",
    });
  }
  return data as T;
}

/**
 * Read a `{ data: [...] }` envelope and require an actual array.
 *
 * `response.data ?? []` returned a non-array payload (for example `{"data":{}}`)
 * typed as an array: `ModelRegistry` stored it as `catalog.agents` and
 * `/admin/models/refresh` then called `.map()` on an object, which escaped as a
 * bare `TypeError` → HTTP 500 outside the `ApiError` taxonomy. `listModels()`
 * already defended against the shape; every list accessor now does.
 */
function requireDataList<T>(response: { data?: unknown }): T[] {
  const data = response.data;
  return Array.isArray(data) ? (data as T[]) : [];
}

/**
 * Read a `{ data: { id } }` envelope and require a usable session id.
 *
 * `requireData()` only proves that `data` is an object, so `{"data":{}}` used to
 * hand `undefined` to the caller: the id then reached
 * `/api/session/undefined/prompt`, the event subscription and the session store,
 * and the caller saw a spurious 404 or a turn that never received a frame.
 */
function requireDataId<T extends object>(response: { data?: unknown }, what: string): T {
  const data = requireData<Record<string, unknown>>(response);
  if (typeof data["id"] !== "string" || data["id"].length === 0) {
    throw ApiError.unavailable(`OpenCode returned ${what} without an id.`, {
      code: "upstream_invalid_json",
    });
  }
  return data as unknown as T;
}

function duration(metrics: Metrics, operation: string, startedAt: bigint): void {
  const seconds = Number(process.hrtime.bigint() - startedAt) / 1e9;
  metrics.upstreamDuration.observe({ operation }, seconds);
}

/** Re-exported so callers can build errors from upstream payloads. */
export type { OpencodeStructuredError };

function abortError(signal: AbortSignal): ApiError {
  const reason = signal.reason;
  if (reason instanceof ApiError && reason.code === "request_cancelled") return reason;
  return new ApiError(499, "timeout_error", "Client closed the request.");
}
