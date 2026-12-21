/**
 * Bounded usage and cost ledger.
 *
 * The default is deliberately in-memory and per replica: an operational
 * accounting view for JSON consumers, not durable billing. No prompt, media,
 * response text or raw credential is retained; callers are bucketed by a
 * non-reversible key fingerprint or `anonymous`.
 *
 * Lifetime totals and breakdowns are kept for the whole process. A bounded ring
 * of recent entries backs windowed queries (`snapshot({ sinceMs })`) and the
 * optional JSONL file (`OPENCODE_USAGE_LEDGER_PATH`), which is rewritten
 * atomically after every change and contains fingerprints only. When the ring
 * evicts entries, lifetime totals still include them; a window that reaches
 * into evicted history reports `window.truncated: true`.
 */
import { randomBytes } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { EMPTY_USAGE, type Usage } from "../types/internal.js";
import { isRecord } from "../util.js";

export type LedgerOutcome = "success" | "failed" | "cancelled";
export type LedgerBreakdown = "byModel" | "bySurface" | "byKey";

export interface UsageTotals {
  turns: number;
  succeeded: number;
  failed: number;
  cancelled: number;
  inputTokens: number;
  outputTokens: number;
  reasoningTokens: number;
  cacheReadTokens: number;
  cacheWriteTokens: number;
  cost: number;
  costReportedTurns: number;
}

export interface UsageLedgerEntry {
  outcome: LedgerOutcome;
  keyFingerprint: string;
  surface: string;
  model: string;
  usage?: Usage;
  cost?: number;
}

/**
 * One buffered ledger entry as exported by `snapshot().recent`, persisted as
 * one JSONL line, and used as the input to window aggregation. `at` is the RFC
 * 3339 form of `atMs`; both come from the ledger clock at `record()` time.
 */
export interface UsageLedgerRecentEntry extends UsageLedgerEntry {
  at: string;
  atMs: number;
}

/**
 * Metadata for a windowed snapshot.
 *
 * `entries` counts retained entries inside the window, `retainedEntries` is the
 * whole ring size, and `truncated` is true when the ring evicted at least one
 * entry whose timestamp falls inside the requested window.
 */
export interface UsageLedgerWindow {
  sinceMs: number;
  untilMs: number;
  windowMs: number;
  entries: number;
  retainedEntries: number;
  truncated: boolean;
}

/**
 * Wire shape of `GET /admin/usage` and `UsageLedger.snapshot()`.
 *
 * Without a window the totals cover the ledger's whole lifetime and `recent`
 * holds the bounded ring. With `sinceMs` every aggregate (including `byModel`,
 * `bySurface` and `byKey`) is recomputed from retained entries at or after that
 * timestamp, and `window` describes the filter.
 */
export interface UsageLedgerSnapshot {
  startedAt: string;
  startedAtMs: number;
  totals: UsageTotals;
  byModel: Record<string, UsageTotals>;
  bySurface: Record<string, UsageTotals>;
  byKey: Record<string, UsageTotals>;
  recent: UsageLedgerRecentEntry[];
  window?: UsageLedgerWindow;
}

export interface UsageLedgerSnapshotOptions {
  /** Inclusive lower bound in epoch milliseconds. Omit for lifetime totals. */
  sinceMs?: number;
  /** Reported in `window.windowMs`; defaults to `untilMs - sinceMs`. */
  windowMs?: number;
}

export interface UsageLedgerOptions {
  /** Injectable clock for tests; defaults to `Date.now`. */
  now?: () => number;
  /** Maximum buffered recent entries; defaults to `USAGE_LEDGER_MAX_RECENT_ENTRIES`. */
  maxRecentEntries?: number;
  /** Optional JSONL persistence path. Unset keeps the ledger memory-only. */
  persistPath?: string;
  /** Maximum persisted file size in bytes; defaults to `USAGE_LEDGER_MAX_FILE_BYTES`. */
  maxFileBytes?: number;
}

/** Default bound on the recent-entry ring. */
export const USAGE_LEDGER_MAX_RECENT_ENTRIES = 1_024;
/** Default bound on the JSONL file, trimming oldest retained entries first. */
export const USAGE_LEDGER_MAX_FILE_BYTES = 4 * 1024 * 1024;

const MAX_MODEL_BUCKETS = 256;
const MAX_KEY_BUCKETS = 128;
const OVERFLOW_BUCKET = "other";
const OUTCOMES: ReadonlySet<string> = new Set(["success", "failed", "cancelled"]);
const USAGE_FIELDS = [
  "inputTokens",
  "outputTokens",
  "reasoningTokens",
  "cacheReadTokens",
  "cacheWriteTokens",
  "totalTokens",
] as const;

function emptyTotals(): UsageTotals {
  return {
    turns: 0,
    succeeded: 0,
    failed: 0,
    cancelled: 0,
    inputTokens: 0,
    outputTokens: 0,
    reasoningTokens: 0,
    cacheReadTokens: 0,
    cacheWriteTokens: 0,
    cost: 0,
    costReportedTurns: 0,
  };
}

function addToTotals(totals: UsageTotals, entry: UsageLedgerEntry): void {
  const usage = entry.usage ?? EMPTY_USAGE;
  totals.turns += 1;
  totals.succeeded += entry.outcome === "success" ? 1 : 0;
  totals.failed += entry.outcome === "failed" ? 1 : 0;
  totals.cancelled += entry.outcome === "cancelled" ? 1 : 0;
  totals.inputTokens += usage.inputTokens;
  totals.outputTokens += usage.outputTokens;
  totals.reasoningTokens += usage.reasoningTokens;
  totals.cacheReadTokens += usage.cacheReadTokens;
  totals.cacheWriteTokens += usage.cacheWriteTokens;
  // Presence, not magnitude: a provider that reports `cost: 0` (common on a free
  // tier) has reported coverage just as much as one that reports a positive
  // amount, and `/admin/usage` must not count the zero as "absent". Negative and
  // non-finite values are still refused.
  if (entry.cost !== undefined && Number.isFinite(entry.cost) && entry.cost >= 0) {
    totals.cost += entry.cost;
    totals.costReportedTurns += 1;
  }
}

function validCost(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : undefined;
}

function cloneUsage(usage: Usage | undefined): Usage | undefined {
  return usage === undefined ? undefined : { ...usage };
}

function cloneRecent(entry: UsageLedgerRecentEntry): UsageLedgerRecentEntry {
  return {
    outcome: entry.outcome,
    keyFingerprint: entry.keyFingerprint,
    surface: entry.surface,
    model: entry.model,
    ...(entry.usage === undefined ? {} : { usage: { ...entry.usage } }),
    ...(entry.cost === undefined ? {} : { cost: entry.cost }),
    at: entry.at,
    atMs: entry.atMs,
  };
}

function parseUsage(value: unknown): Usage | undefined {
  if (!isRecord(value)) return undefined;
  const usage = { ...EMPTY_USAGE };
  for (const field of USAGE_FIELDS) {
    const candidate = value[field];
    if (typeof candidate !== "number" || !Number.isFinite(candidate) || candidate < 0) return undefined;
    usage[field] = candidate;
  }
  return usage;
}

/** Validate one persisted JSONL line; malformed or hand-edited lines are ignored. */
function parsePersistedEntry(value: unknown): UsageLedgerRecentEntry | undefined {
  if (!isRecord(value)) return undefined;
  const outcome = value["outcome"];
  const keyFingerprint = value["keyFingerprint"];
  const surface = value["surface"];
  const model = value["model"];
  const atMs = value["atMs"];
  if (typeof outcome !== "string" || !OUTCOMES.has(outcome)) return undefined;
  if (typeof keyFingerprint !== "string" || keyFingerprint.length > 256) return undefined;
  if (typeof surface !== "string" || surface.length > 256) return undefined;
  if (typeof model !== "string" || model.length > 1_024) return undefined;
  if (typeof atMs !== "number" || !Number.isFinite(atMs) || atMs < 0) return undefined;
  let usage: Usage | undefined;
  if (value["usage"] !== undefined) {
    usage = parseUsage(value["usage"]);
    if (usage === undefined) return undefined;
  }
  let cost: number | undefined;
  if (value["cost"] !== undefined) {
    cost = validCost(value["cost"]);
    if (cost === undefined) return undefined;
  }
  return {
    outcome: outcome as LedgerOutcome,
    keyFingerprint,
    surface,
    model,
    ...(usage === undefined ? {} : { usage }),
    ...(cost === undefined ? {} : { cost }),
    at: new Date(atMs).toISOString(),
    atMs,
  };
}

let tempCounter = 0;

/**
 * Write a file atomically: temp file in the same directory, fsync, rename.
 * The temp name carries pid, a per-process counter and random bytes so two
 * processes never share a temp path; the rename is the only visible update.
 */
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

export class UsageLedger {
  readonly #now: () => number;
  readonly #maxRecentEntries: number;
  readonly #maxFileBytes: number;
  readonly #persistPath?: string;
  #startedAtMs: number;
  readonly #totals: UsageTotals = emptyTotals();
  readonly #byModel = new Map<string, UsageTotals>();
  readonly #bySurface = new Map<string, UsageTotals>();
  readonly #byKey = new Map<string, UsageTotals>();
  readonly #recent: UsageLedgerRecentEntry[] = [];
  #droppedEntries = 0;
  #lastDroppedAtMs = 0;

  constructor(nowOrOptions: number | UsageLedgerOptions = {}) {
    const options: UsageLedgerOptions = typeof nowOrOptions === "number" ? { now: () => nowOrOptions } : nowOrOptions;
    this.#now = options.now ?? Date.now;
    this.#maxRecentEntries = Math.max(1, Math.floor(options.maxRecentEntries ?? USAGE_LEDGER_MAX_RECENT_ENTRIES));
    this.#maxFileBytes = Math.max(1, Math.floor(options.maxFileBytes ?? USAGE_LEDGER_MAX_FILE_BYTES));
    this.#persistPath = options.persistPath;
    this.#startedAtMs = this.#now();
    this.#loadPersisted();
    if (this.#recent.length > 0) this.#startedAtMs = this.#recent[0]?.atMs ?? this.#startedAtMs;
  }

  /** Current ledger clock in epoch milliseconds (injectable in tests). */
  now(): number {
    return this.#now();
  }

  record(entry: UsageLedgerEntry): void {
    const atMs = this.#now();
    const cost = validCost(entry.cost);
    const usage = cloneUsage(entry.usage);
    const recent: UsageLedgerRecentEntry = {
      outcome: entry.outcome,
      keyFingerprint: entry.keyFingerprint,
      surface: entry.surface,
      model: entry.model,
      ...(usage === undefined ? {} : { usage }),
      ...(cost === undefined ? {} : { cost }),
      at: new Date(atMs).toISOString(),
      atMs,
    };
    this.#apply(recent);
    this.#persist();
  }

  snapshot(options: UsageLedgerSnapshotOptions = {}): UsageLedgerSnapshot {
    if (options.sinceMs === undefined) {
      return {
        startedAt: new Date(this.#startedAtMs).toISOString(),
        startedAtMs: this.#startedAtMs,
        totals: { ...this.#totals },
        byModel: snapshotMap(this.#byModel),
        bySurface: snapshotMap(this.#bySurface),
        byKey: snapshotMap(this.#byKey),
        recent: this.#recent.map(cloneRecent),
      };
    }

    const sinceMs = options.sinceMs;
    const untilMs = this.#now();
    const matched = this.#recent.filter((entry) => entry.atMs >= sinceMs);
    const totals = emptyTotals();
    const byModel = new Map<string, UsageTotals>();
    const bySurface = new Map<string, UsageTotals>();
    const byKey = new Map<string, UsageTotals>();
    for (const entry of matched) {
      addToTotals(totals, entry);
      bumpBucket(byModel, entry.model, entry, MAX_MODEL_BUCKETS);
      bumpBucket(bySurface, entry.surface, entry, Number.POSITIVE_INFINITY);
      bumpBucket(byKey, entry.keyFingerprint, entry, MAX_KEY_BUCKETS);
    }
    return {
      startedAt: new Date(this.#startedAtMs).toISOString(),
      startedAtMs: this.#startedAtMs,
      totals,
      byModel: snapshotMap(byModel),
      bySurface: snapshotMap(bySurface),
      byKey: snapshotMap(byKey),
      recent: matched.map(cloneRecent),
      window: {
        sinceMs,
        untilMs,
        windowMs: options.windowMs ?? Math.max(0, untilMs - sinceMs),
        entries: matched.length,
        retainedEntries: this.#recent.length,
        truncated: this.#droppedEntries > 0 && this.#lastDroppedAtMs >= sinceMs,
      },
    };
  }

  /**
   * Clear lifetime totals, breakdowns, the recent ring and the persisted file.
   * Returns the number of lifetime turns that were cleared.
   */
  reset(): number {
    const cleared = this.#totals.turns;
    Object.assign(this.#totals, emptyTotals());
    this.#byModel.clear();
    this.#bySurface.clear();
    this.#byKey.clear();
    this.#recent.length = 0;
    this.#droppedEntries = 0;
    this.#lastDroppedAtMs = 0;
    this.#startedAtMs = this.#now();
    this.#persist();
    return cleared;
  }

  #apply(entry: UsageLedgerRecentEntry): void {
    addToTotals(this.#totals, entry);
    bumpBucket(this.#byModel, entry.model, entry, MAX_MODEL_BUCKETS);
    bumpBucket(this.#bySurface, entry.surface, entry, Number.POSITIVE_INFINITY);
    bumpBucket(this.#byKey, entry.keyFingerprint, entry, MAX_KEY_BUCKETS);
    this.#recent.push(entry);
    while (this.#recent.length > this.#maxRecentEntries) {
      const dropped = this.#recent.shift();
      if (dropped === undefined) break;
      this.#droppedEntries += 1;
      this.#lastDroppedAtMs = Math.max(this.#lastDroppedAtMs, dropped.atMs);
    }
  }

  #loadPersisted(): void {
    const filePath = this.#persistPath;
    if (filePath === undefined) return;
    const raw = readTailBounded(filePath, this.#maxFileBytes);
    if (raw === undefined) return;
    for (const line of raw.split("\n")) {
      if (line.trim() === "") continue;
      let parsed: unknown;
      try {
        parsed = JSON.parse(line);
      } catch {
        continue;
      }
      const entry = parsePersistedEntry(parsed);
      if (entry !== undefined) this.#apply(entry);
    }
  }

  #serialize(): string {
    const lines: Array<{ line: string; bytes: number }> = [];
    for (const entry of this.#recent) {
      const line = JSON.stringify(entry);
      lines.push({ line, bytes: Buffer.byteLength(line, "utf8") + 1 });
    }
    // Prefer the newest entries when the file cap is tight, then restore
    // chronological order for the next load.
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
    return selected.length === 0 ? "" : `${selected.join("\n")}\n`;
  }

  #persist(): void {
    const filePath = this.#persistPath;
    if (filePath === undefined) return;
    try {
      writeFileAtomic(filePath, this.#serialize());
    } catch {
      // Persistence is an operational aid, never a reason to fail a completed
      // turn. The in-memory ledger remains accurate and the next write retries.
    }
  }
}

function bumpBucket(
  map: Map<string, UsageTotals>,
  rawKey: string,
  entry: UsageLedgerEntry,
  limit: number,
): void {
  let key = rawKey.length > 0 ? rawKey : "unknown";
  let totals = map.get(key);
  if (totals === undefined) {
    if (map.size >= limit) key = OVERFLOW_BUCKET;
    totals = map.get(key) ?? emptyTotals();
    map.set(key, totals);
  }
  addToTotals(totals, entry);
}

function snapshotMap(map: ReadonlyMap<string, UsageTotals>): Record<string, UsageTotals> {
  return Object.fromEntries([...map].map(([key, totals]) => [key, { ...totals }]));
}
