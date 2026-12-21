/**
 * Bounded in-memory per-model health and circuit-breaker state.
 *
 * The free tier limits usage per model, so retrying a rate-limited model on
 * every caller pays a failed upstream attempt each time. A short cooldown
 * remembered per model lets fallback selection prefer a healthy candidate
 * without ever removing the requested model from the candidate list.
 */

export const DEFAULT_MODEL_COOLDOWN_MS = 30_000;
export const DEFAULT_MODEL_HEALTH_MAX_ENTRIES = 512;

export interface ModelFailureLike {
  status?: number;
  code?: string;
  retryAfterMs?: number;
}

export interface ModelHealthEntry {
  model: string;
  state: "open" | "closed";
  healthy: boolean;
  consecutiveFailures: number;
  failureCount: number;
  lastFailureAt: number | null;
  lastFailureCode: string | null;
  lastFailureStatus: number | null;
  lastSuccessAt: number | null;
  cooldownUntil: number | null;
  /** Milliseconds left in the current cooldown; `0` when healthy. */
  retryAfterMs: number;
}

export interface ModelHealthSnapshot {
  checkedAt: number;
  defaultCooldownMs: number;
  entries: ModelHealthEntry[];
}

export interface ModelHealthOptions {
  /** Deterministic clock for tests; defaults to `Date.now`. */
  now?: () => number;
  defaultCooldownMs?: number;
  maxEntries?: number;
}

interface ModelHealthRecord {
  model: string;
  consecutiveFailures: number;
  failureCount: number;
  lastFailureAt?: number;
  lastFailureCode?: string;
  lastFailureStatus?: number;
  lastSuccessAt?: number;
  cooldownUntil?: number;
}

/** True for provider/model overload and rate-limit failures worth remembering. */
export function isRetryableModelFailure(error: ModelFailureLike): boolean {
  if (error.code === "request_cancelled" || error.code === "upstream_unauthorized") return false;
  if (error.status === 429 || error.status === 502 || error.status === 503) return true;
  return (
    error.code === "provider.free-limit" ||
    error.code === "provider.rate-limit" ||
    error.code === "provider.unavailable" ||
    error.code === "overloaded_error"
  );
}

export class ModelHealthRegistry {
  readonly #entries = new Map<string, ModelHealthRecord>();
  readonly #now: () => number;
  readonly #defaultCooldownMs: number;
  readonly #maxEntries: number;

  constructor(options: ModelHealthOptions = {}) {
    this.#now = options.now ?? Date.now;
    this.#defaultCooldownMs =
      options.defaultCooldownMs !== undefined &&
      Number.isFinite(options.defaultCooldownMs) &&
      options.defaultCooldownMs > 0
        ? options.defaultCooldownMs
        : DEFAULT_MODEL_COOLDOWN_MS;
    this.#maxEntries = Math.max(
      1,
      Math.floor(options.maxEntries ?? DEFAULT_MODEL_HEALTH_MAX_ENTRIES),
    );
  }

  get defaultCooldownMs(): number {
    return this.#defaultCooldownMs;
  }

  /**
   * Record one retryable failure. Returns false when the error is not a
   * provider/model rate-limit or overload failure and nothing was recorded.
   */
  recordFailure(model: string, error: ModelFailureLike): boolean {
    if (!isRetryableModelFailure(error)) return false;
    const now = this.#now();
    let record = this.#entries.get(model);
    if (record !== undefined) {
      this.#entries.delete(model);
    } else {
      this.#evictOldestIfFull();
      record = { model, consecutiveFailures: 0, failureCount: 0 };
    }
    record.consecutiveFailures += 1;
    record.failureCount += 1;
    record.lastFailureAt = now;
    record.lastFailureCode = error.code;
    record.lastFailureStatus = error.status;
    const retryAfterMs = error.retryAfterMs;
    const cooldownMs =
      retryAfterMs !== undefined && Number.isFinite(retryAfterMs) && retryAfterMs > 0
        ? retryAfterMs
        : this.#defaultCooldownMs;
    record.cooldownUntil = now + cooldownMs;
    this.#entries.set(model, record);
    return true;
  }

  /** Clear the cooldown and consecutive failure count after a successful turn. */
  recordSuccess(model: string): void {
    const now = this.#now();
    let record = this.#entries.get(model);
    if (record !== undefined) {
      this.#entries.delete(model);
    } else {
      this.#evictOldestIfFull();
      record = { model, consecutiveFailures: 0, failureCount: 0 };
    }
    record.consecutiveFailures = 0;
    record.cooldownUntil = undefined;
    record.lastSuccessAt = now;
    this.#entries.set(model, record);
  }

  /** True when the model is unknown or its cooldown has elapsed. */
  isHealthy(model: string): boolean {
    const record = this.#entries.get(model);
    if (record === undefined) return true;
    if (record.cooldownUntil === undefined) return true;
    return this.#now() >= record.cooldownUntil;
  }

  entry(model: string): ModelHealthEntry | undefined {
    const record = this.#entries.get(model);
    return record === undefined ? undefined : this.#view(record, this.#now());
  }

  snapshot(): ModelHealthSnapshot {
    const now = this.#now();
    const entries = [...this.#entries.values()]
      .map((record) => this.#view(record, now))
      .sort((left, right) => left.model.localeCompare(right.model));
    return { checkedAt: now, defaultCooldownMs: this.#defaultCooldownMs, entries };
  }

  #view(record: ModelHealthRecord, now: number): ModelHealthEntry {
    const open = record.cooldownUntil !== undefined && now < record.cooldownUntil;
    return {
      model: record.model,
      state: open ? "open" : "closed",
      healthy: !open,
      consecutiveFailures: record.consecutiveFailures,
      failureCount: record.failureCount,
      lastFailureAt: record.lastFailureAt ?? null,
      lastFailureCode: record.lastFailureCode ?? null,
      lastFailureStatus: record.lastFailureStatus ?? null,
      lastSuccessAt: record.lastSuccessAt ?? null,
      cooldownUntil: open ? (record.cooldownUntil ?? null) : null,
      retryAfterMs: open && record.cooldownUntil !== undefined ? Math.max(0, record.cooldownUntil - now) : 0,
    };
  }

  #evictOldestIfFull(): void {
    if (this.#entries.size < this.#maxEntries) return;
    const oldest = this.#entries.keys().next();
    if (oldest.done !== true) this.#entries.delete(oldest.value);
  }
}
