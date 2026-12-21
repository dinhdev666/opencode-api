/**
 * Sticky session cache.
 *
 * OpenAI and Anthropic clients resend the full conversation on every request.
 * Reusing the OpenCode session that already holds that prefix avoids replaying
 * the entire transcript (and re-uploading every attachment) on each turn, while
 * an explicit prefix check keeps the optimisation from ever changing semantics:
 * whenever the stored prefix does not match, the gateway falls back to a fresh
 * session and replays the conversation.
 *
 * Records are grouped by a conversation root key (the first message plus model,
 * agent and tool-set fingerprint). Several sessions may share a root, which
 * keeps two clients that opened with the same prompt from evicting each other;
 * the prefix check picks the right candidate.
 */
import { createHash, type Hash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import type { Config } from "../config.js";
import type { Logger } from "../logger.js";
import type { Metrics } from "../metrics/registry.js";
import type { InternalMessage } from "../types/internal.js";

/** Maximum number of cached sessions sharing one conversation root. */
const MAX_CANDIDATES_PER_ROOT = 4;

/**
 * Sentinel for a record whose permission profile is unknown.
 *
 * A record persisted before the profile existed cannot be proven to match a live
 * request, so it is loaded (the sweeper still expires it) but never reused. No
 * request ever produces this value: `permissionProfileFor()` returns either
 * `"default"` or `"deny-native-tools"`.
 */
const UNKNOWN_PERMISSION_PROFILE = "unknown";

/** Sentinel for a record whose tool fingerprint is unknown. Never matches a request. */
const UNKNOWN_TOOLS_HASH = "unknown";

/**
 * Characters fed into prefix/whole-conversation digests, exposed for tests.
 *
 * `acquire()` used to join and hash one candidate's prefix at a time, so a
 * conversation under the full `MAX_CANDIDATES_PER_ROOT` records was serialised
 * once per candidate. Counting the characters proves the single ascending pass
 * hashes each delivered message a bounded number of times instead.
 */
export const sessionHashStats = {
  serialisedCharacters: 0,
};

export interface SessionRecord {
  key: string;
  sessionId: string;
  model: string;
  agent: string;
  variant?: string;
  /**
   * Permission profile the upstream session was created under.
   *
   * The built-in tool deny rules are applied when the request declares tools, so
   * a session created without them must never serve a request that needs them
   * (and vice versa).
   */
  permissionProfile: string;
  /** Fingerprint of the tool definitions the session was created for. */
  toolsHash: string;
  /** Number of client messages already present in the upstream session. */
  deliveredCount: number;
  /** Hash over the first `deliveredCount` client messages. */
  prefixHash: string;
  createdAt: number;
  lastUsedAt: number;
  busy: boolean;
  reusedCount: number;
  /** Upstream may still emit frames from the turn that produced this record. */
  possibleLeftovers?: boolean;
  /** Assistant message ids observed during that turn. */
  lastMessageIds?: string[];
}

export interface AcquireInput {
  key?: string;
  model: string;
  agent: string;
  variant?: string;
  messages: InternalMessage[];
  /** Fingerprint of the tool definitions, so sessions are not shared across tool sets. */
  toolsHash: string;
  /**
   * Permission profile the session needs. Compared against the stored profile so
   * a session created with a different deny/open decision is never reused; this
   * also covers the explicit `x-conversation-id` path, which bypasses `deriveKey`.
   */
  permissionProfile: string;
  /**
   * Skip every cached candidate and start a new upstream session while keeping
   * the conversation key, so the replacement is cached under the same key (used
   * to recover after the upstream session vanished).
   */
  fresh?: boolean;
  /**
   * Commit metadata: the turn ended before the upstream's turn-level terminal,
   * so the next reuse must guard against late frames from this turn.
   */
  possibleLeftovers?: boolean;
  /** Commit metadata: assistant message ids observed in the turn. */
  lastMessageIds?: readonly string[];
}

/**
 * Every reason `acquire()` can report, as a closed set.
 *
 * The runtime list stays private; only `AcquireReason` is exported, so a caller
 * cannot iterate the vocabulary. Adding a branch that reports something new
 * without extending this list fails the metrics test, which pins the label set,
 * rather than minting a new time series per request.
 */
const ACQUIRE_REASONS = Object.freeze([
  "cache-disabled",
  "empty-conversation",
  "forced-fresh",
  "no-record",
  "prefix-match",
  "session-busy",
  "model-or-agent-changed",
  "permission-profile-changed",
  "tool-set-changed",
  "conversation-shrank",
  "prefix-mismatch",
] as const);

/** Why `acquire()` reused or refused a cached upstream session. */
export type AcquireReason = (typeof ACQUIRE_REASONS)[number];

export interface AcquireResult {
  sessionId?: string;
  reused: boolean;
  /** Messages that still need to be delivered upstream. */
  pending: InternalMessage[];
  /** All messages of this request, in order. */
  messages: InternalMessage[];
  key: string;
  /** Why the cached session was or was not used. */
  reason: AcquireReason;
  /** Present when the reused record may still have frames in flight upstream. */
  possibleLeftovers?: boolean;
  /** Assistant ids belonging to the previous turn of a reused record. */
  previousMessageIds?: readonly string[];
}

export class SessionStore {
  readonly #config: Config;
  readonly #log: Logger;
  readonly #metrics: Metrics;
  readonly #records = new Map<string, SessionRecord[]>();
  /**
   * Number of records currently in `#records`.
   *
   * Maintained by every mutation so `size()` and the eviction pre-check stay
   * constant-time: `commit()` runs on the request path of every completed turn,
   * and counting the entries by traversal made the pre-check a full scan at the
   * default cap. Every path that adds or drops a record updates it — `#load()`,
   * `commit()`, `#remove()`, `release()` (only with `keep === false`),
   * `invalidate()`, `clear()` and `sweep()`.
   */
  #entryCount = 0;
  #sweepTimer?: NodeJS.Timeout;
  #saveTimer?: NodeJS.Timeout;
  /**
   * Guard against a re-entrant save.
   *
   * `#save()` is synchronous, so two writes can never interleave; the flag makes
   * that explicit and stops a schedule raised while a save is running from
   * starting a second one.
   */
  #saving = false;
  /** Suffix for the next atomic-write temporary file. */
  #saveSequence = 0;
  #onEvict?: (sessionId: string) => void;
  /**
   * Sessions evicted before an `onEvict` handler was attached.
   *
   * `#load()` trims an over-cap or expired persisted file during construction,
   * which is before the host can call `onEvict()`. Those ids used to be dropped
   * silently, so the upstream sessions they named were never deleted and
   * accumulated on a pinned instance. They are queued here and delivered as soon
   * as the handler arrives.
   */
  readonly #pendingEvictions: string[] = [];

  constructor(config: Config, log: Logger, metrics: Metrics) {
    this.#config = config;
    this.#log = log;
    this.#metrics = metrics;
    if (config.sessionPersist) this.#load();
    this.#publishGauges();
  }

  onEvict(handler: (sessionId: string) => void): void {
    this.#onEvict = handler;
    // Deliver anything the load-time trim already dropped. Draining the queue
    // through `#notifyEvict` keeps one delivery path and one error policy.
    while (this.#pendingEvictions.length > 0) {
      const sessionId = this.#pendingEvictions.shift();
      if (sessionId !== undefined) this.#notifyEvict(sessionId);
    }
  }

  startSweeper(intervalMs = 60_000): void {
    if (this.#sweepTimer) return;
    this.#sweepTimer = setInterval(() => this.sweep(), intervalMs);
    this.#sweepTimer.unref?.();
  }

  stop(): void {
    if (this.#sweepTimer) clearInterval(this.#sweepTimer);
    if (this.#saveTimer) clearTimeout(this.#saveTimer);
    this.#sweepTimer = undefined;
    this.#saveTimer = undefined;
    // The shutdown path has no async contract: flush synchronously so a pending
    // debounced write cannot be lost when the process exits.
    if (this.#config.sessionPersist) this.#save();
  }

  /** Total number of cached sessions. */
  size(): number {
    return this.#entryCount;
  }

  list(): SessionRecord[] {
    const flat: SessionRecord[] = [];
    for (const candidates of this.#records.values()) flat.push(...candidates);
    return flat.sort((a, b) => b.lastUsedAt - a.lastUsedAt);
  }

  /**
   * True when this conversation key has at least one cached record.
   *
   * `DELETE /admin/sessions/{key}` only needs the boolean, and `list()` would
   * flatten and sort every record (up to `OPENCODE_SESSION_MAX`) to answer it.
   */
  has(key: string): boolean {
    const candidates = this.#records.get(key);
    return candidates !== undefined && candidates.length > 0;
  }

  /**
   * Decide whether an existing upstream session can serve this request.
   *
   * Returns the pending messages and the key that must be passed to `commit`
   * once the completion has been produced.
   */
  acquire(input: AcquireInput): AcquireResult {
    const key = input.key ?? deriveKey(input);
    const messages = input.messages;

    if (!this.#config.sessionCacheEnabled) {
      return { reused: false, pending: messages, messages, key, reason: "cache-disabled" };
    }
    if (messages.length === 0) {
      return { reused: false, pending: messages, messages, key, reason: "empty-conversation" };
    }
    if (input.fresh === true) {
      // Force a brand-new upstream session but keep `key`, so `commit()` caches
      // the replacement where the next turn will look for it.
      return { reused: false, pending: messages, messages, key, reason: "forced-fresh" };
    }

    const candidates = this.#records.get(key);
    if (!candidates || candidates.length === 0) {
      return { reused: false, pending: messages, messages, key, reason: "no-record" };
    }

    let sawBusy = false;
    let sawModelChange = false;
    let sawPermissionChange = false;
    let sawToolChange = false;
    let sawShrink = false;

    /**
     * Prefix hash per delivered count, computed in one ascending pass.
     *
     * A conversation can hold up to `MAX_CANDIDATES_PER_ROOT` records, so hashing
     * each candidate's prefix separately joined and re-serialised the whole
     * delivered transcript once per candidate — with media attachments that is
     * megabytes of avoidable copying per turn. The candidates' prefixes are
     * nested, so the digest up to each length is taken from a single hash stream
     * fed one message at a time (`Hash#copy()` advances nothing).
     */
    const verifiedPrefixHashes = new Map<number, string>();
    const deliveredCounts = [
      ...new Set(
        candidates
          .filter(
            (record) =>
              !record.busy &&
              record.model === input.model &&
              record.agent === input.agent &&
              record.variant === input.variant &&
              record.permissionProfile === input.permissionProfile &&
              record.toolsHash === input.toolsHash &&
              record.deliveredCount <= messages.length,
          )
          .map((record) => record.deliveredCount),
      ),
    ].sort((left, right) => left - right);
    if (deliveredCounts.length > 0) {
      const hash = createHash("sha256");
      try {
        hash.update("[");
        let serialised = 0;
        for (const count of deliveredCounts) {
          serialised = hashFeedRange(hash, messages, serialised, count);
          verifiedPrefixHashes.set(count, hash.copy().update("]").digest("hex"));
        }
      } finally {
        // `createHash` holds an OpenSSL context; release it on every exit.
        hash.destroy();
      }
    }

    for (const record of candidates) {
      if (record.busy) {
        sawBusy = true;
        continue;
      }
      if (record.model !== input.model || record.agent !== input.agent || record.variant !== input.variant) {
        sawModelChange = true;
        continue;
      }
      // The session carries the permission set it was created with and the tool
      // set it was created for. Reusing it for a request that needs either a
      // different one would leave the agent unrestricted (or deny it tools
      // nobody asked to deny), so both are part of the identity.
      if (record.permissionProfile !== input.permissionProfile) {
        sawPermissionChange = true;
        continue;
      }
      if (record.toolsHash !== input.toolsHash) {
        sawToolChange = true;
        continue;
      }
      if (record.deliveredCount > messages.length) {
        sawShrink = true;
        continue;
      }
      if (verifiedPrefixHashes.get(record.deliveredCount) !== record.prefixHash) continue;

      let pending = messages.slice(record.deliveredCount);
      // The client echoes back the assistant turn the upstream session already
      // contains; sending it again would duplicate the turn.
      while (pending.length > 0 && pending[0]?.role === "assistant") {
        pending = pending.slice(1);
      }
      if (pending.length === 0) continue;

      record.busy = true;
      record.lastUsedAt = Date.now();
      return {
        sessionId: record.sessionId,
        reused: true,
        pending,
        messages,
        key,
        reason: "prefix-match",
        ...(record.possibleLeftovers === true ? { possibleLeftovers: true } : {}),
        ...(record.lastMessageIds !== undefined && record.lastMessageIds.length > 0
          ? { previousMessageIds: [...record.lastMessageIds] }
          : {}),
      };
    }

    const reason = sawBusy
      ? "session-busy"
      : sawModelChange
        ? "model-or-agent-changed"
        : sawPermissionChange
          ? "permission-profile-changed"
          : sawToolChange
            ? "tool-set-changed"
            : sawShrink
              ? "conversation-shrank"
              : "prefix-mismatch";

    return { reused: false, pending: messages, messages, key, reason };
  }

  /** Record the upstream session that now holds this conversation. */
  commit(key: string, sessionId: string, input: AcquireInput): void {
    const candidates = this.#records.get(key) ?? [];
    const existing = candidates.find((record) => record.sessionId === sessionId);

    const record: SessionRecord = {
      key,
      sessionId,
      model: input.model,
      agent: input.agent,
      variant: input.variant,
      permissionProfile: input.permissionProfile,
      toolsHash: input.toolsHash,
      deliveredCount: input.messages.length,
      prefixHash: hashMessages(input.messages),
      createdAt: existing?.createdAt ?? Date.now(),
      lastUsedAt: Date.now(),
      busy: false,
      possibleLeftovers: input.possibleLeftovers === true,
      lastMessageIds: input.lastMessageIds === undefined ? [] : [...input.lastMessageIds],
      // Reuse is the only signal that the sticky cache is working; without this
      // `/admin/sessions` always reported `reusedCount: 0`.
      reusedCount: existing ? existing.reusedCount + 1 : 0,
    };

    const others = candidates.filter((candidate) => candidate.sessionId !== sessionId);
    // The replaced record disappears from the bucket and the new one appears, so
    // the bucket grows by one at most.
    const replaced = candidates.length - others.length;
    others.unshift(record);

    // Drop the oldest *idle* sessions that share this root. A busy record is
    // serving an in-flight turn, and the eviction hook deletes its upstream
    // session, so evicting it would fail that turn (and its later `release()`
    // would find nothing). The bucket is therefore allowed to stay above
    // `MAX_CANDIDATES_PER_ROOT` until the turn releases — exactly like
    // `#evictIfNeeded()`, which stops when every record is busy.
    let trimmed = 0;
    while (others.length > MAX_CANDIDATES_PER_ROOT) {
      // Index 0 is the record this `commit()` just unshifted: the trim may never
      // drop it, exactly like the previous `pop()` from the tail could not.
      let index = others.length - 1;
      while (index >= 1 && others[index]?.busy === true) index -= 1;
      if (index < 1) break;
      const removed = others.splice(index, 1)[0];
      if (!removed) break;
      trimmed += 1;
      this.#notifyEvict(removed.sessionId);
    }

    this.#entryCount += 1 - replaced - trimmed;
    this.#records.set(key, others);
    this.#evictIfNeeded();
    this.#publishGauges();
    this.#scheduleSave();
  }

  /**
   * Clear the busy flag after a completion.
   *
   * When `keep` is false the session is dropped as well, which is what happens
   * after a failed turn.
   */
  release(key: string, sessionId?: string, keep = true): void {
    const candidates = this.#records.get(key);
    if (!candidates) return;

    let dropped = 0;
    const remaining: SessionRecord[] = [];
    for (const record of candidates) {
      const targeted = sessionId === undefined || record.sessionId === sessionId;
      if (!targeted) {
        remaining.push(record);
        continue;
      }
      if (keep) {
        remaining.push({ ...record, busy: false });
      } else {
        this.#notifyEvict(record.sessionId);
        dropped += 1;
      }
    }

    // A release that keeps the record only rewrites it; the failed-turn drop is
    // the path that removes entries. Clearing `busy` can also make a bucket that
    // `commit()` deliberately left above the per-root cap trimmable again: until
    // this ran, the overflow stayed until the next commit or sweep.
    let trimmed = 0;
    while (remaining.length > MAX_CANDIDATES_PER_ROOT) {
      let victimIndex = -1;
      for (let index = 0; index < remaining.length; index += 1) {
        const record = remaining[index];
        if (record === undefined || record.busy) continue;
        const current = victimIndex === -1 ? undefined : remaining[victimIndex];
        // Ties fall back to insertion order: the bucket is newest-first, so the
        // later entry is the older record (the same rule `commit()` uses).
        if (current === undefined || record.lastUsedAt <= current.lastUsedAt) victimIndex = index;
      }
      if (victimIndex === -1) break;
      const [removed] = remaining.splice(victimIndex, 1);
      if (removed === undefined) break;
      trimmed += 1;
      this.#notifyEvict(removed.sessionId);
    }
    this.#entryCount -= dropped + trimmed;
    if (remaining.length === 0) this.#records.delete(key);
    else this.#records.set(key, remaining);

    this.#evictIfNeeded();
    this.#publishGauges();
    this.#scheduleSave();
  }

  /** Drop a session after an upstream failure so the next call starts clean. */
  invalidate(key: string, reason: string, sessionId?: string): void {
    const candidates = this.#records.get(key);
    if (!candidates) return;

    const remaining = candidates.filter((record) => {
      const targeted = sessionId === undefined || record.sessionId === sessionId;
      if (!targeted) return true;
      this.#log.debug({ key, sessionId: record.sessionId, reason }, "dropping sticky session");
      this.#notifyEvict(record.sessionId);
      return false;
    });

    this.#entryCount -= candidates.length - remaining.length;
    if (remaining.length === 0) this.#records.delete(key);
    else this.#records.set(key, remaining);

    this.#publishGauges();
    this.#scheduleSave();
  }

  clear(): number {
    const removed = this.size();
    for (const candidates of this.#records.values()) {
      for (const record of candidates) this.#notifyEvict(record.sessionId);
    }
    this.#records.clear();
    this.#entryCount = 0;
    this.#publishGauges();
    this.#scheduleSave();
    return removed;
  }

  sweep(now = Date.now()): number {
    let removed = 0;
    // A record can only stay busy while a request is in flight. Anything busy for
    // longer than the upstream timeout budget is the remains of a crashed turn
    // and must not be kept alive by the busy check.
    const staleBusyMs = Math.max(this.#config.sessionTtlMs, this.#config.upstreamRequestTimeoutMs * 2 + 60_000);
    for (const [key, candidates] of this.#records) {
      const remaining = candidates.filter((record) => {
        const idleFor = now - record.lastUsedAt;
        if (record.busy && idleFor <= staleBusyMs) return true;
        if (!record.busy && idleFor <= this.#config.sessionTtlMs) return true;
        this.#notifyEvict(record.sessionId);
        removed += 1;
        return false;
      });
      if (remaining.length === 0) this.#records.delete(key);
      else this.#records.set(key, remaining);
    }
    this.#entryCount -= removed;
    if (removed > 0) {
      this.#log.debug({ removed }, "expired sticky sessions");
      this.#publishGauges();
      this.#scheduleSave();
    }
    return removed;
  }

  #evictIfNeeded(): void {
    const max = this.#config.sessionMaxEntries;
    if (this.#entryCount <= max) return;

    // Evict the least recently used idle record, without flattening and sorting
    // the cache: one pass over the buckets finds it. Ties (records committed in
    // the same millisecond) fall back to bucket insertion order, which is what
    // the previous ascending stable sort produced.
    let overflow = this.#entryCount - max;
    while (overflow > 0) {
      const victim = this.#oldestEvictable();
      if (victim === undefined) break;
      this.#remove(victim.key, victim.sessionId);
      overflow -= 1;
    }
  }

  /** Least recently used idle record; `undefined` when every record is busy. */
  #oldestEvictable(): SessionRecord | undefined {
    let oldest: SessionRecord | undefined;
    for (const candidates of this.#records.values()) {
      for (const record of candidates) {
        if (record.busy) continue;
        if (oldest === undefined || record.lastUsedAt < oldest.lastUsedAt) oldest = record;
      }
    }
    return oldest;
  }

  #remove(key: string, sessionId: string): void {
    const candidates = this.#records.get(key);
    if (!candidates) return;
    const remaining = candidates.filter((record) => record.sessionId !== sessionId);
    this.#entryCount -= candidates.length - remaining.length;
    if (remaining.length === 0) this.#records.delete(key);
    else this.#records.set(key, remaining);
    this.#notifyEvict(sessionId);
  }

  #notifyEvict(sessionId: string): void {
    if (this.#onEvict === undefined) {
      // No handler yet (the constructor's load-time trim). Queue the id so the
      // upstream session is still deleted once `onEvict()` is wired up, instead
      // of leaking it for the life of the process.
      this.#pendingEvictions.push(sessionId);
      return;
    }
    try {
      this.#onEvict(sessionId);
    } catch {
      /* eviction hooks must not break request handling */
    }
  }

  #publishGauges(): void {
    // The entry count is already maintained by every mutation, so only the busy
    // count needs a walk. Going through `list()` flattened and sorted up to
    // `sessionMaxEntries` records to compute two integers that the order does not
    // affect, on every commit, release, invalidate, clear and sweep.
    let busy = 0;
    for (const candidates of this.#records.values()) {
      for (const record of candidates) if (record.busy) busy += 1;
    }
    this.#metrics.sessionCache.set({ state: "entries" }, this.#entryCount);
    this.#metrics.sessionCache.set({ state: "busy" }, busy);
  }

  #persistPath(): string {
    return path.join(this.#config.dataDir, "sessions.json");
  }

  /**
   * Fingerprint of the process that owns the persisted `ses_*` ids.
   *
   * `OPENCODE_SESSION_PERSIST` is only meaningful while the upstream server that
   * created those ids survives: they die with it, and the default configuration
   * spawns a fresh `opencode serve` for every gateway run
   * (`UpstreamProcess#spawn`). `Config.instanceId` defaults to
   * `opencode-api-<pid>`, so a restart reads a different fingerprint and the
   * stale cache is dropped instead of costing one wasted `prompt()` (404) and one
   * discarded session per conversation. Pinning `OPENCODE_INSTANCE_ID`
   * deliberately keeps the cache across restarts, which is only correct for a
   * long-lived upstream (`OPENCODE_SERVER_URL`).
   */
  #fingerprint(): string {
    return this.#config.instanceId;
  }

  #load(): void {
    let raw: string;
    try {
      raw = fs.readFileSync(this.#persistPath(), "utf8");
    } catch (error) {
      // No persisted state yet is the normal first-run case; any other read
      // failure is worth one warning instead of silently losing the cache.
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
        this.#log.warn(
          { err: error instanceof Error ? error.message : String(error) },
          "could not read persisted sessions",
        );
      }
      return;
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(raw);
    } catch (error) {
      // A crash or ENOSPC during the old direct write left a truncated file that
      // used to be treated as absent without a trace.
      this.#log.warn(
        { err: error instanceof Error ? error.message : String(error) },
        "persisted sessions file is corrupt; ignoring it",
      );
      return;
    }
    if (typeof parsed !== "object" || parsed === null) {
      this.#log.warn("persisted sessions file has an unexpected shape; ignoring it");
      return;
    }
    const envelope = parsed as Record<string, unknown>;
    const fingerprint = envelope["fingerprint"];
    // An unversioned file (written before this format) has no fingerprint and
    // is treated like a foreign one: its ids cannot be proven to belong to the
    // upstream this process is talking to.
    if (envelope["version"] !== PERSIST_VERSION || fingerprint !== this.#fingerprint()) {
      this.#log.info(
        { persistedBy: typeof fingerprint === "string" ? fingerprint : "unknown" },
        "ignoring sticky sessions persisted by another gateway instance",
      );
      return;
    }
    const records = envelope["records"];
    if (typeof records !== "object" || records === null) return;
    const now = Date.now();
    let restored = 0;
    for (const value of Object.values(records as Record<string, unknown>)) {
      const record = restoreRecord(value);
      if (!record) continue;
      if (now - record.lastUsedAt > this.#config.sessionTtlMs) {
        // The upstream this record names may still be alive (a pinned instance
        // with a configured server), so an expired record must go through the
        // eviction hook rather than disappear with its upstream session.
        this.#pendingEvictions.push(record.sessionId);
        continue;
      }
      const candidates = this.#records.get(record.key) ?? [];
      candidates.push(record);
      this.#records.set(record.key, candidates);
      restored += 1;
    }
    this.#entryCount += restored;
    if (restored > 0) this.#log.info({ restored }, "restored sticky sessions from disk");
    // A file written under a higher cap (or a lowered
    // `OPENCODE_SESSION_MAX_ENTRIES`) used to stay above the maximum until the
    // next successful commit, so `session_entries` over-reported the cap.
    this.#evictIfNeeded();
  }

  #scheduleSave(): void {
    if (!this.#config.sessionPersist) return;
    // Do not restart an armed timer: `commit`/`release`/`invalidate`/`clear`/
    // `sweep` all call this, so a busy gateway used to push the write out for as
    // long as traffic lasted and then flush the whole cache in one synchronous
    // burst on the thread that is delivering SSE frames. The window is anchored
    // on the first mutation instead, which bounds how long a change can stay
    // unpersisted.
    if (this.#saveTimer) return;
    this.#saveTimer = setTimeout(() => {
      this.#saveTimer = undefined;
      this.#save();
    }, 1_000);
    this.#saveTimer.unref?.();
  }

  #save(): void {
    if (!this.#config.sessionPersist) return;
    // The write is synchronous, so it cannot interleave with another save; the
    // flag keeps a re-entrant schedule from starting a second one.
    if (this.#saving) return;
    this.#saving = true;
    try {
      fs.mkdirSync(this.#config.dataDir, { recursive: true });
      const records: Record<string, SessionRecord> = {};
      for (const record of this.list()) {
        records[`${record.key}:${record.sessionId}`] = { ...record, busy: false };
      }
      const payload: PersistedSessions = {
        version: PERSIST_VERSION,
        fingerprint: this.#fingerprint(),
        records,
      };
      // Write to a temporary file in the same directory and rename it over the
      // target: a crash or ENOSPC mid-write leaves the previous complete file
      // instead of a truncated one that the next start would silently drop.
      const target = this.#persistPath();
      this.#saveSequence += 1;
      const temporary = path.join(
        this.#config.dataDir,
        `.sessions.json.${process.pid}.${this.#saveSequence}.tmp`,
      );
      try {
        fs.writeFileSync(temporary, JSON.stringify(payload), "utf8");
        fs.renameSync(temporary, target);
      } catch (error) {
        try {
          fs.unlinkSync(temporary);
        } catch {
          /* the temporary file may never have been created */
        }
        throw error;
      }
    } catch (error) {
      this.#log.warn({ err: error instanceof Error ? error.message : String(error) }, "could not persist sessions");
    } finally {
      this.#saving = false;
    }
  }
}

/**
 * Shape of `<OPENCODE_DATA_DIR>/sessions.json`.
 *
 * `fingerprint` identifies the process that owns the persisted `ses_*` ids, so a
 * cache written by an earlier gateway run (whose upstream server is gone) is
 * ignored on load. `version` is bumped whenever the record shape or the
 * fingerprint rule changes; an older or unreadable file is dropped rather than
 * migrated, because the cache is only an optimisation.
 */
interface PersistedSessions {
  version: number;
  fingerprint: string;
  records: Record<string, SessionRecord>;
}

const PERSIST_VERSION = 1;

function isNonEmptyString(value: unknown): value is string {
  return typeof value === "string" && value.length > 0;
}

function isFiniteNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value);
}

/**
 * Validate one persisted record.
 *
 * A corrupt or older entry used to be restored anyway: with a missing
 * `lastUsedAt` every comparison in `sweep()` is false (`NaN`), so the record was
 * immortal. `lastUsedAt` is recovered from `createdAt` instead of dropping an
 * otherwise usable session.
 */
function restoreRecord(value: unknown): SessionRecord | undefined {
  if (typeof value !== "object" || value === null) return undefined;
  const candidate = value as Record<string, unknown>;

  const key = candidate["key"];
  const sessionId = candidate["sessionId"];
  const model = candidate["model"];
  const agent = candidate["agent"];
  const prefixHash = candidate["prefixHash"];
  if (!isNonEmptyString(key)) return undefined;
  if (!isNonEmptyString(sessionId)) return undefined;
  if (!isNonEmptyString(model)) return undefined;
  if (!isNonEmptyString(agent)) return undefined;
  if (!isNonEmptyString(prefixHash)) return undefined;

  const deliveredCount = candidate["deliveredCount"];
  if (typeof deliveredCount !== "number" || !Number.isSafeInteger(deliveredCount) || deliveredCount <= 0) {
    return undefined;
  }

  const createdAt = candidate["createdAt"];
  if (!isFiniteNumber(createdAt)) return undefined;

  const persistedLastUsedAt = candidate["lastUsedAt"];
  const lastUsedAt = isFiniteNumber(persistedLastUsedAt) ? persistedLastUsedAt : createdAt;
  // TTL is applied by the caller so an expired record can still be queued for
  // upstream deletion instead of vanishing here.

  const variant = candidate["variant"];
  const reusedCount = candidate["reusedCount"];
  const permissionProfile = candidate["permissionProfile"];
  const toolsHash = candidate["toolsHash"];
  return {
    key,
    sessionId,
    model,
    agent,
    variant: isNonEmptyString(variant) ? variant : undefined,
    // A record written before these fields existed cannot be proven to match the
    // request in flight, so it is kept but never reused.
    permissionProfile: isNonEmptyString(permissionProfile) ? permissionProfile : UNKNOWN_PERMISSION_PROFILE,
    toolsHash: isNonEmptyString(toolsHash) ? toolsHash : UNKNOWN_TOOLS_HASH,
    deliveredCount,
    prefixHash,
    createdAt,
    lastUsedAt,
    busy: false,
    reusedCount: isFiniteNumber(reusedCount) && reusedCount >= 0 ? reusedCount : 0,
    possibleLeftovers: candidate["possibleLeftovers"] === true,
    lastMessageIds: Array.isArray(candidate["lastMessageIds"])
      ? candidate["lastMessageIds"].filter(isNonEmptyString)
      : [],
  };
}

/**
 * Stable conversation key derived from the request when no explicit key is sent.
 *
 * Only the first message is used, because it is the one turn that never changes
 * as a conversation grows. Two conversations that share an opening prompt end up
 * under the same root but are disambiguated by the prefix check in `acquire`.
 */
export function deriveKey(input: AcquireInput): string {
  // The root message is embedded as *raw* JSON, exactly where
  // `JSON.stringify({ …, root })` would have put it, so keys stay identical to
  // the ones written by earlier versions while the message itself is serialised
  // at most once (see `messageJson`).
  const root = input.messages[0];
  const rootJson = root === undefined ? "null" : serialiseMessage(root);
  const head =
    `{"model":${JSON.stringify(input.model)},` +
    `"agent":${JSON.stringify(input.agent)},` +
    `"variant":${JSON.stringify(input.variant ?? null)},` +
    `"tools":${JSON.stringify(input.toolsHash)},` +
    `"permissions":${JSON.stringify(input.permissionProfile)},` +
    `"root":`;
  return createHash("sha256").update(head + rootJson + "}").digest("hex").slice(0, 32);
}

/**
 * Memoised `JSON.stringify` of one message, keyed by object identity.
 *
 * A turn hashes the same conversation several times: `acquire()` for every
 * matching candidate, `commit()` for the record and `deriveKey()` for the root
 * message. Re-serialising the whole array each time copied every base64 media
 * payload again, so each message object is serialised at most once and the
 * strings are reused. Weak keys let a message be collected with its hashes.
 *
 * Messages are built per request and never mutated after they are hashed, which
 * is what makes the cached string authoritative for the object's lifetime.
 */
const messageJson = new WeakMap<InternalMessage, string>();

/**
 * Serialise a message array exactly as `JSON.stringify(messages)` would.
 *
 * `JSON.stringify` of an array is `"[" + item,item + "]"` for every message
 * shape this gateway builds, so joining the memoised per-message strings is
 * byte-identical to stringifying the array. Persisted prefix hashes and session
 * keys therefore stay compatible with hashes written by earlier versions.
 */
function serialiseMessage(message: InternalMessage): string {
  const cached = messageJson.get(message);
  if (cached !== undefined) return cached;
  const json = JSON.stringify(message);
  messageJson.set(message, json);
  return json;
}

/**
 * Feed `messages[from, to)` into `hash` as `JSON.stringify` would spell them.
 *
 * Shared by `hashMessages()` and the single ascending pass in `acquire()`, so both
 * produce the same byte stream; the returned index lets the caller continue the
 * same stream at the next prefix length. Every message fed is counted in
 * `sessionHashStats`, which is what proves the prefixes are hashed in one pass.
 */
function hashFeedRange(hash: Hash, messages: InternalMessage[], from: number, to: number): number {
  let index = from;
  while (index < to) {
    const message = messages[index];
    // `noUncheckedIndexedAccess` cannot see that the caller bounds `to` by the
    // array length; a hole is impossible in an array built by `slice`/`map`, so
    // skipping it cannot change the digest.
    if (message !== undefined) {
      const part = serialiseMessage(message);
      sessionHashStats.serialisedCharacters += part.length;
      hash.update(index === 0 ? part : `,${part}`);
    }
    index += 1;
  }
  return index;
}

/**
 * Hash the conversation exactly as `JSON.stringify(messages)` would.
 *
 * `JSON.stringify` of an array is `"[" + item,item + "]"` for every message
 * shape this gateway builds, so the stream is assembled from the memoised
 * per-message strings and is byte-identical to stringifying the array. Persisted
 * prefix hashes and session keys therefore stay compatible with hashes written by
 * earlier versions.
 *
 * The bytes are fed incrementally rather than joined first: `acquire()` hashes
 * one prefix per cached candidate, and joining a conversation that carries
 * base64 media copied megabytes it then threw away.
 */
export function hashMessages(messages: InternalMessage[]): string {
  const hash = createHash("sha256");
  try {
    hash.update("[");
    hashFeedRange(hash, messages, 0, messages.length);
    hash.update("]");
    return hash.digest("hex");
  } finally {
    // `createHash` holds an OpenSSL context; release it on every exit.
    hash.destroy();
  }
}

/** Stable hash of tool definitions, used to keep sessions tool-set specific. */
export function hashTools(tools: { name: string; description?: string; parameters: unknown }[]): string {
  if (tools.length === 0) return "none";
  const normalised = tools
    .map((tool) => ({ name: tool.name, description: tool.description ?? "", parameters: tool.parameters }))
    // Compared by code unit, never with `localeCompare`: the digest is folded into
    // `deriveKey()` and persisted in `sessions.json`, so a locale- or ICU-dependent
    // ordering would make two gateways (or one gateway after a Node upgrade) hash
    // the same tool set differently and silently lose the sticky cache.
    .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
  return createHash("sha256").update(JSON.stringify(normalised)).digest("hex").slice(0, 16);
}
