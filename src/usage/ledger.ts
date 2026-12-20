/**
 * Process-lifetime usage and cost ledger.
 *
 * Deliberately in-memory and per replica: it is an operational accounting view
 * for JSON consumers, not durable billing. No prompt, media, response text or
 * raw credential is retained; callers are bucketed by a non-reversible key
 * fingerprint or `anonymous`.
 */
import { EMPTY_USAGE, type Usage } from "../types/internal.js";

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

export interface UsageLedgerSnapshot {
  startedAt: string;
  startedAtMs: number;
  totals: UsageTotals;
  byModel: Record<string, UsageTotals>;
  bySurface: Record<string, UsageTotals>;
  byKey: Record<string, UsageTotals>;
}

const MAX_MODEL_BUCKETS = 256;
const MAX_KEY_BUCKETS = 128;
const OVERFLOW_BUCKET = "other";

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
  if (entry.cost !== undefined && Number.isFinite(entry.cost) && entry.cost > 0) {
    totals.cost += entry.cost;
    totals.costReportedTurns += 1;
  }
}

export class UsageLedger {
  readonly #startedAtMs: number;
  readonly #totals: UsageTotals = emptyTotals();
  readonly #byModel = new Map<string, UsageTotals>();
  readonly #bySurface = new Map<string, UsageTotals>();
  readonly #byKey = new Map<string, UsageTotals>();

  constructor(now = Date.now()) {
    this.#startedAtMs = now;
  }

  record(entry: UsageLedgerEntry): void {
    addToTotals(this.#totals, entry);
    bumpBucket(this.#byModel, entry.model, entry, MAX_MODEL_BUCKETS);
    bumpBucket(this.#bySurface, entry.surface, entry, Number.POSITIVE_INFINITY);
    bumpBucket(this.#byKey, entry.keyFingerprint, entry, MAX_KEY_BUCKETS);
  }

  snapshot(): UsageLedgerSnapshot {
    return {
      startedAt: new Date(this.#startedAtMs).toISOString(),
      startedAtMs: this.#startedAtMs,
      totals: { ...this.#totals },
      byModel: snapshotMap(this.#byModel),
      bySurface: snapshotMap(this.#bySurface),
      byKey: snapshotMap(this.#byKey),
    };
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
