/**
 * `Idempotency-Key` replay for the four model-executing POST routes.
 *
 * State is isolated per caller fingerprint + route + key. Complete JSON and SSE
 * responses (including terminal errors) are cached under a bounded TTL, entry
 * count and response size. A disconnect/abandonment or an oversized response
 * releases the key so a retry can execute normally instead of replaying a
 * partial answer.
 *
 * The default store is process-local. Setting `OPENCODE_IDEMPOTENCY_PATH`
 * (`persistPath`) adds a bounded JSONL file: only completed, non-expired
 * entries are written, atomically (temp file + fsync + rename), and loaded on
 * startup so a single-gateway restart keeps its replay window. Pending,
 * abandoned and oversized responses never reach disk. Scopes carry the caller
 * fingerprint, never a raw credential, and persisted headers are restricted to
 * representation headers. The file is a single-writer store: temp names are
 * pid/random scoped, but concurrent replicas sharing one path are
 * last-writer-wins, not a distributed lock.
 */
import { createHash, randomBytes } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import type { FastifyReply, FastifyRequest } from "fastify";
import { requestKeyFingerprint } from "../auth.js";
import { ApiError } from "../errors.js";
import { isRecord } from "../util.js";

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
/**
 * Response headers that describe the cached representation itself.
 *
 * Everything else is request-specific and is supplied fresh by the replaying
 * request's own hooks: CORS headers and `vary` come from the current Origin,
 * `x-request-id` from the current request, `retry-after` from the current error
 * path, and hop-by-hop headers (`connection`, `content-length`, `date`, ...) from
 * the HTTP layer. Capturing the original response wholesale replayed a stale
 * `access-control-allow-origin` for the first caller's origin and an expired
 * `retry-after` from an old 429.
 */
const REPRESENTATION_HEADERS = new Set([
  "content-type",
  "content-encoding",
  "content-language",
  "content-disposition",
  "content-location",
  "cache-control",
  "x-accel-buffering",
]);

export interface IdempotencyStoreOptions {
  ttlMs?: number;
  maxEntries?: number;
  maxBytes?: number;
  maxTotalBytes?: number;
  /** Optional JSONL persistence path. Unset keeps the store memory-only. */
  persistPath?: string;
  /** Maximum persisted file size in bytes; derived from `maxTotalBytes` when omitted. */
  maxFileBytes?: number;
  /** Injectable clock for tests; defaults to `Date.now`. */
  now?: () => number;
}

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
    if (value === undefined || !REPRESENTATION_HEADERS.has(name.toLowerCase())) continue;
    result[name.toLowerCase()] = Array.isArray(value) ? value.map(String) : String(value);
  }
  return result;
}

/** A persisted entry as written to one JSONL line. */
interface PersistedEntry {
  scope: string;
  bodyHash: string;
  statusCode: number;
  headers: Record<string, string | string[]>;
  bodyBase64: string;
  expiresAt: number;
}

/** Validate persisted headers and keep only representation headers. */
function parsePersistedHeaders(value: unknown): Record<string, string | string[]> | undefined {
  if (!isRecord(value)) return undefined;
  for (const header of Object.values(value)) {
    if (typeof header === "string") continue;
    if (Array.isArray(header) && header.every((item) => typeof item === "string")) continue;
    return undefined;
  }
  return replayHeaders(value as Record<string, string | string[] | number | undefined>);
}

function decodeBody(value: unknown): Buffer | undefined {
  if (typeof value !== "string") return undefined;
  if (value.length % 4 !== 0 || !/^[A-Za-z0-9+/]*={0,2}$/.test(value)) return undefined;
  const buffer = Buffer.from(value, "base64");
  return buffer.toString("base64") === value ? buffer : undefined;
}

function parsePersistedLine(line: string): PersistedEntry | undefined {
  let parsed: unknown;
  try {
    parsed = JSON.parse(line);
  } catch {
    return undefined;
  }
  if (!isRecord(parsed)) return undefined;
  const scope = parsed["scope"];
  const hash = parsed["bodyHash"];
  const statusCode = parsed["statusCode"];
  const headers = parsePersistedHeaders(parsed["headers"]);
  const body = parsed["bodyBase64"];
  const expiresAt = parsed["expiresAt"];
  if (typeof scope !== "string" || scope.length === 0 || scope.length > 1_024) return undefined;
  if (typeof hash !== "string" || !/^[a-f0-9]{64}$/.test(hash)) return undefined;
  if (typeof statusCode !== "number" || !Number.isInteger(statusCode) || statusCode < 100 || statusCode > 599) {
    return undefined;
  }
  if (headers === undefined) return undefined;
  if (typeof body !== "string") return undefined;
  if (typeof expiresAt !== "number" || !Number.isFinite(expiresAt) || expiresAt <= 0) return undefined;
  return { scope, bodyHash: hash, statusCode, headers, bodyBase64: body, expiresAt };
}

let tempCounter = 0;

/** Temp file + fsync + rename; unique per process and call. */
function writeFileAtomic(filePath: string, contents: string): void {
  const directory = path.dirname(filePath);
  fs.mkdirSync(directory, { recursive: true });
  tempCounter += 1;
  const temp = path.join(
    directory,
    `.${path.basename(filePath)}.${process.pid}.${tempCounter}.${randomBytes(4).toString("hex")}.tmp`,
  );
  let fd: number | undefined;
  try {
    fd = fs.openSync(temp, "w", 0o600);
    fs.writeFileSync(fd, contents, "utf8");
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fd = undefined;
    fs.renameSync(temp, filePath);
  } catch (error) {
    if (fd !== undefined) {
      try {
        fs.closeSync(fd);
      } catch {
        /* the original failure is the one worth reporting */
      }
    }
    try {
      fs.unlinkSync(temp);
    } catch {
      /* temp may not exist */
    }
    throw error;
  }
}

/** Read at most the last `maxBytes` of a file, returning undefined when absent. */
function readTailBounded(filePath: string, maxBytes: number): string | undefined {
  let fd: number | undefined;
  try {
    fd = fs.openSync(filePath, "r");
    const stat = fs.fstatSync(fd);
    const start = Math.max(0, stat.size - maxBytes);
    const length = stat.size - start;
    const buffer = Buffer.alloc(length);
    let offset = 0;
    while (offset < length) {
      const read = fs.readSync(fd, buffer, offset, length - offset, start + offset);
      if (read <= 0) break;
      offset += read;
    }
    return buffer.subarray(0, offset).toString("utf8");
  } catch {
    return undefined;
  } finally {
    if (fd !== undefined) {
      try {
        fs.closeSync(fd);
      } catch {
        /* read-only descriptor */
      }
    }
  }
}

export class IdempotencyStore {
  readonly #entries = new Map<string, Entry>();
  readonly #ttlMs: number;
  readonly #maxEntries: number;
  readonly #maxBytes: number;
  readonly #maxTotalBytes: number;
  readonly #persistPath?: string;
  readonly #maxFileBytes: number;
  readonly #now: () => number;
  #totalBytes = 0;

  constructor(options: IdempotencyStoreOptions = {}) {
    this.#ttlMs = options.ttlMs ?? IDEMPOTENCY_TTL_MS;
    this.#maxEntries = options.maxEntries ?? IDEMPOTENCY_MAX_ENTRIES;
    this.#maxBytes = options.maxBytes ?? IDEMPOTENCY_MAX_RESPONSE_BYTES;
    this.#maxTotalBytes = options.maxTotalBytes ?? IDEMPOTENCY_MAX_TOTAL_BYTES;
    this.#persistPath = options.persistPath;
    this.#now = options.now ?? Date.now;
    // Base64 inflates bodies by ~4/3; leave room for JSON framing and headers.
    this.#maxFileBytes = Math.max(
      1,
      Math.floor(options.maxFileBytes ?? Math.ceil(this.#maxTotalBytes * 1.5) + 1024 * 1024),
    );
    this.#loadPersisted();
  }

  size(): number {
    if (this.#prune()) this.#persist();
    return this.#entries.size;
  }

  /**
   * Drop a pending capture for a request rejected by admission control before
   * its route ran. The rejection is not cached or persisted, so a later retry
   * with the same key executes normally once the policy permits it.
   */
  abandon(request: FastifyRequest): boolean {
    if (request.method !== "POST" || !IDEMPOTENCY_PATHS.has(request.routeOptions?.url ?? "")) return false;
    const rawKey = request.headers["idempotency-key"];
    if (rawKey === undefined) return false;
    const key = Array.isArray(rawKey) ? rawKey[0] : rawKey;
    if (typeof key !== "string" || !IDEMPOTENCY_KEY_PATTERN.test(key)) return false;
    const scope = `${requestKeyFingerprint(request)}\u0000${request.routeOptions?.url ?? ""}\u0000${key}`;
    const entry = this.#entries.get(scope);
    if (entry === undefined || entry.state !== "pending") return false;
    this.#entries.delete(scope);
    // Stop the installed capture wrappers from recording the rejection body.
    entry.oversize = true;
    this.#forget(entry);
    entry.resolveSettled();
    return true;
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
      if (this.#prune()) this.#persist();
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

    if (this.#prune()) this.#persist();
    const hadCapacity = this.#hasCapacity();
    // Capacity eviction can remove completed entries from disk even though the
    // new request is still pending and not itself persisted.
    this.#persist();
    if (!hadCapacity) return false;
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
        entry.expiresAt = this.#now() + this.#ttlMs;
        this.#persist();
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

  #prune(): boolean {
    const now = this.#now();
    let removed = false;
    for (const [scope, entry] of this.#entries) {
      if (entry.state === "done" && entry.expiresAt !== undefined && entry.expiresAt <= now) {
        this.#entries.delete(scope);
        this.#forget(entry);
        removed = true;
      }
    }
    return removed;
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

  #loadPersisted(): void {
    const filePath = this.#persistPath;
    if (filePath === undefined) return;
    const raw = readTailBounded(filePath, this.#maxFileBytes);
    if (raw === undefined) return;
    const now = this.#now();
    for (const line of raw.split("\n")) {
      if (line.trim() === "") continue;
      const parsed = parsePersistedLine(line);
      if (parsed === undefined || parsed.expiresAt <= now) continue;
      const body = decodeBody(parsed.bodyBase64);
      if (body === undefined || body.length > this.#maxBytes) continue;
      const existing = this.#entries.get(parsed.scope);
      if (existing !== undefined) {
        this.#entries.delete(parsed.scope);
        this.#forget(existing);
      }
      const entry = newEntry(parsed.bodyHash);
      entry.state = "done";
      entry.statusCode = parsed.statusCode;
      entry.headers = parsed.headers;
      entry.chunks = body.length > 0 ? [body] : [];
      entry.bytes = body.length;
      entry.expiresAt = parsed.expiresAt;
      entry.resolveSettled();
      this.#entries.set(parsed.scope, entry);
      this.#totalBytes += body.length;
      while (this.#entries.size > this.#maxEntries || this.#totalBytes > this.#maxTotalBytes) {
        const oldest = this.#entries.keys().next().value;
        if (oldest === undefined) break;
        const removed = this.#entries.get(oldest);
        this.#entries.delete(oldest);
        if (removed !== undefined) this.#forget(removed);
      }
    }
  }

  #persist(): void {
    const filePath = this.#persistPath;
    if (filePath === undefined) return;
    try {
      const now = this.#now();
      const lines: Array<{ line: string; bytes: number }> = [];
      for (const [scope, entry] of this.#entries) {
        if (entry.state !== "done" || entry.oversize || entry.expiresAt === undefined || entry.expiresAt <= now) {
          continue;
        }
        if (entry.bytes > this.#maxBytes) continue;
        const record: PersistedEntry = {
          scope,
          bodyHash: entry.bodyHash,
          statusCode: entry.statusCode,
          headers: entry.headers,
          bodyBase64: Buffer.concat(entry.chunks, entry.bytes).toString("base64"),
          expiresAt: entry.expiresAt,
        };
        const line = JSON.stringify(record);
        lines.push({ line, bytes: Buffer.byteLength(line, "utf8") + 1 });
      }
      const selected: string[] = [];
      let total = 0;
      for (let index = lines.length - 1; index >= 0; index -= 1) {
        const item = lines[index];
        if (item === undefined) continue;
        if (item.bytes > this.#maxFileBytes - total) continue;
        selected.push(item.line);
        total += item.bytes;
      }
      selected.reverse();
      if (selected.length === 0 && !fs.existsSync(filePath)) return;
      writeFileAtomic(filePath, selected.length === 0 ? "" : `${selected.join("\n")}\n`);
    } catch {
      // Persistence is best effort: a completed response must still return and
      // remain replayable in memory when the filesystem refuses a write.
    }
  }
}
