/**
 * In-memory `Idempotency-Key` replay for the four model-executing POST routes.
 *
 * State is process-local and isolated per caller fingerprint + route + key.
 * Complete JSON and SSE responses (including terminal errors) are cached under
 * a bounded TTL, entry count and response size. A disconnect/abandonment or an
 * oversized response releases the key so a retry can execute normally instead
 * of replaying a partial answer.
 */
import { createHash } from "node:crypto";
import type { FastifyReply, FastifyRequest } from "fastify";
import { requestKeyFingerprint } from "../auth.js";
import { ApiError } from "../errors.js";

export const IDEMPOTENCY_TTL_MS = 10 * 60_000;
export const IDEMPOTENCY_MAX_ENTRIES = 1_000;
export const IDEMPOTENCY_MAX_RESPONSE_BYTES = 2 * 1024 * 1024;
export const IDEMPOTENCY_MAX_TOTAL_BYTES = 64 * 1024 * 1024;
const IDEMPOTENCY_KEY_PATTERN = /^[A-Za-z0-9._:-]{1,128}$/;
const IDEMPOTENCY_PATHS: ReadonlySet<string> = new Set([
  "/v1/chat/completions",
  "/v1/responses",
  "/v1/completions",
  "/v1/messages",
]);
const DROPPED_REPLAY_HEADERS = new Set([
  "x-request-id",
  "connection",
  "keep-alive",
  "transfer-encoding",
  "date",
  "idempotency-replayed",
]);

interface Entry {
  state: "pending" | "done";
  bodyHash: string;
  statusCode: number;
  headers: Record<string, string | string[]>;
  chunks: Buffer[];
  bytes: number;
  oversize: boolean;
  expiresAt?: number;
  readonly settled: Promise<void>;
  readonly resolveSettled: () => void;
}

function newEntry(bodyHash: string): Entry {
  let resolveSettled!: () => void;
  const settled = new Promise<void>((resolve) => {
    resolveSettled = resolve;
  });
  return {
    state: "pending",
    bodyHash,
    statusCode: 200,
    headers: {},
    chunks: [],
    bytes: 0,
    oversize: false,
    settled,
    resolveSettled,
  };
}

function stableStringify(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value) ?? "null";
  if (Array.isArray(value)) return `[${value.map((item) => stableStringify(item)).join(",")}]`;
  const record = value as Record<string, unknown>;
  return `{${Object.keys(record)
    .sort()
    .map((key) => `${JSON.stringify(key)}:${stableStringify(record[key])}`)
    .join(",")}}`;
}

function bodyHash(body: unknown): string {
  return createHash("sha256").update(stableStringify(body), "utf8").digest("hex");
}

function replayHeaders(raw: Record<string, string | string[] | number | undefined>): Record<string, string | string[]> {
  const result: Record<string, string | string[]> = {};
  for (const [name, value] of Object.entries(raw)) {
    if (value === undefined || DROPPED_REPLAY_HEADERS.has(name.toLowerCase())) continue;
    result[name.toLowerCase()] = Array.isArray(value) ? value.map(String) : String(value);
  }
  return result;
}

export class IdempotencyStore {
  readonly #entries = new Map<string, Entry>();
  readonly #ttlMs: number;
  readonly #maxEntries: number;
  readonly #maxBytes: number;
  readonly #maxTotalBytes: number;
  #totalBytes = 0;

  constructor(options: { ttlMs?: number; maxEntries?: number; maxBytes?: number; maxTotalBytes?: number } = {}) {
    this.#ttlMs = options.ttlMs ?? IDEMPOTENCY_TTL_MS;
    this.#maxEntries = options.maxEntries ?? IDEMPOTENCY_MAX_ENTRIES;
    this.#maxBytes = options.maxBytes ?? IDEMPOTENCY_MAX_RESPONSE_BYTES;
    this.#maxTotalBytes = options.maxTotalBytes ?? IDEMPOTENCY_MAX_TOTAL_BYTES;
  }

  size(): number {
    this.#prune();
    return this.#entries.size;
  }

  /**
   * Handle idempotency for one request.
   * Returns `true` when a replay was sent (the caller must stop); `false` when
   * this request is the new owner and its raw response is being captured.
   */
  async handle(request: FastifyRequest, reply: FastifyReply): Promise<boolean> {
    if (request.method !== "POST" || !IDEMPOTENCY_PATHS.has(request.routeOptions?.url ?? "")) return false;
    const rawKey = request.headers["idempotency-key"];
    if (rawKey === undefined) return false;
    const key = Array.isArray(rawKey) ? rawKey[0] : rawKey;
    if (typeof key !== "string" || !IDEMPOTENCY_KEY_PATTERN.test(key)) {
      throw ApiError.badRequest(
        "`Idempotency-Key` must be 1-128 characters from A-Z, a-z, 0-9, '.', '_', ':' or '-'.",
        { code: "invalid_request", param: "Idempotency-Key" },
      );
    }
    const scope = `${requestKeyFingerprint(request)}\u0000${request.routeOptions?.url ?? ""}\u0000${key}`;
    const hash = bodyHash(request.body);

    for (;;) {
      this.#prune();
      const existing = this.#entries.get(scope);
      if (existing === undefined) break;
      if (existing.bodyHash !== hash) {
        throw new ApiError(409, "invalid_request_error", "This Idempotency-Key was already used with a different request body.", {
          code: "idempotency_key_reused",
          param: "Idempotency-Key",
        });
      }
      if (existing.state === "pending") {
        await existing.settled;
        continue;
      }
      this.#replay(reply, existing);
      return true;
    }

    this.#prune();
    if (!this.#hasCapacity()) return false;
    const entry = newEntry(hash);
    this.#entries.set(scope, entry);
    this.#capture(reply, scope, entry);
    return false;
  }

  #replay(reply: FastifyReply, entry: Entry): void {
    const body = Buffer.concat(entry.chunks, entry.bytes);
    reply.code(entry.statusCode);
    reply.headers({ ...entry.headers, "idempotency-replayed": "true" });
    reply.send(body);
  }

  #capture(reply: FastifyReply, scope: string, entry: Entry): void {
    const raw = reply.raw;
    let finished = false;
    let inOriginalEnd = false;

    const captureHeaders = (statusCode?: number): void => {
      if (statusCode !== undefined) entry.statusCode = statusCode;
      else entry.statusCode = raw.statusCode;
      entry.headers = replayHeaders(raw.getHeaders());
    };

    const captureChunk = (chunk: unknown, encoding?: unknown): void => {
      if (entry.oversize || chunk === undefined || chunk === null) return;
      let buffer: Buffer;
      if (typeof chunk === "string") {
        buffer = Buffer.from(chunk, typeof encoding === "string" && encoding !== "buffer" ? (encoding as BufferEncoding) : "utf8");
      } else if (Buffer.isBuffer(chunk)) {
        buffer = chunk;
      } else if (chunk instanceof Uint8Array) {
        buffer = Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
      } else {
        buffer = Buffer.from(String(chunk), "utf8");
      }
      entry.bytes += buffer.byteLength;
      this.#totalBytes += buffer.byteLength;
      if (entry.bytes > this.#maxBytes || this.#totalBytes > this.#maxTotalBytes) {
        entry.oversize = true;
        entry.chunks = [];
        this.#totalBytes = Math.max(0, this.#totalBytes - entry.bytes);
        entry.bytes = 0;
        return;
      }
      entry.chunks.push(buffer);
    };

    const finalize = (completed: boolean): void => {
      if (finished) return;
      finished = true;
      if (entry.oversize || !completed) {
        if (this.#entries.get(scope) === entry) {
          this.#entries.delete(scope);
          this.#forget(entry);
        }
      } else {
        captureHeaders();
        entry.state = "done";
        entry.expiresAt = Date.now() + this.#ttlMs;
      }
      entry.resolveSettled();
    };

    const originalWriteHead = raw.writeHead.bind(raw);
    raw.writeHead = ((statusCode: number, statusMessage?: string | Record<string, unknown>, headers?: Record<string, unknown>) => {
      if (typeof statusMessage === "object" && statusMessage !== null) {
        const result = originalWriteHead(statusCode, statusMessage as never);
        entry.statusCode = statusCode;
        entry.headers = replayHeaders(raw.getHeaders());
        return result;
      }
      const result =
        headers === undefined
          ? originalWriteHead(statusCode, statusMessage as string | undefined)
          : originalWriteHead(statusCode, statusMessage as string, headers as never);
      entry.statusCode = statusCode;
      entry.headers = replayHeaders(raw.getHeaders());
      return result;
    }) as typeof raw.writeHead;

    const originalWrite = raw.write.bind(raw);
    raw.write = ((chunk: unknown, encoding?: unknown, callback?: unknown) => {
      if (entry.statusCode === 200 && entry.headers && Object.keys(entry.headers).length === 0) captureHeaders();
      if (!inOriginalEnd) captureChunk(chunk, encoding);
      return originalWrite(chunk as never, encoding as never, callback as never);
    }) as typeof raw.write;

    const originalEnd = raw.end.bind(raw);
    raw.end = ((chunk?: unknown, encoding?: unknown, callback?: unknown) => {
      captureHeaders();
      captureChunk(chunk, encoding);
      inOriginalEnd = true;
      let result;
      try {
        result = originalEnd(chunk as never, encoding as never, callback as never);
      } finally {
        inOriginalEnd = false;
      }
      finalize(true);
      return result;
    }) as typeof raw.end;

    raw.once("close", () => {
      finalize(raw.writableFinished);
    });
  }

  #prune(): void {
    const now = Date.now();
    for (const [scope, entry] of this.#entries) {
      if (entry.state === "done" && entry.expiresAt !== undefined && entry.expiresAt <= now) {
        this.#entries.delete(scope);
        this.#forget(entry);
      }
    }
  }

  #hasCapacity(): boolean {
    if (this.#entries.size < this.#maxEntries && this.#totalBytes < this.#maxTotalBytes) return true;
    for (const [scope, entry] of this.#entries) {
      if (entry.state === "done") {
        this.#entries.delete(scope);
        this.#forget(entry);
        if (this.#entries.size < this.#maxEntries && this.#totalBytes < this.#maxTotalBytes) return true;
      }
    }
    return false;
  }

  #forget(entry: Entry): void {
    if (entry.bytes <= 0) return;
    this.#totalBytes = Math.max(0, this.#totalBytes - entry.bytes);
    entry.bytes = 0;
    entry.chunks = [];
  }
}
