import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createLogger } from "../src/logger.js";
import { createMetrics } from "../src/metrics/registry.js";
import { SessionStore, deriveKey, hashMessages, hashTools, sessionHashStats } from "../src/upstream/sessions.js";
import type { InternalMessage, ToolDefinition } from "../src/types/internal.js";
import { testConfig } from "./helpers/context.js";

const USER_1: InternalMessage = { role: "user", text: "Hello" };
const ASSISTANT_1: InternalMessage = { role: "assistant", text: "Hi there" };
const USER_2: InternalMessage = { role: "user", text: "What is 2+2?" };
const ASSISTANT_2: InternalMessage = { role: "assistant", text: "4" };

function store(overrides: Parameters<typeof testConfig>[0] = {}): SessionStore {
  const config = testConfig({ sessionPersist: false, ...overrides });
  return new SessionStore(config, createLogger(config), createMetrics({ enabled: false }));
}

const tempDirs: string[] = [];

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
  }
});

/**
 * Construct a persistent store whose `sessions.json` contains `records`.
 *
 * The file is written in the persisted envelope and, unless `fingerprint` says
 * otherwise, claims to have been written by the store's own instance (the
 * matching case). Pass a different fingerprint to simulate a file left behind by
 * an earlier gateway run.
 */
function persistedStore(records: Record<string, unknown>, fingerprint?: string): SessionStore {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-sessions-"));
  tempDirs.push(dataDir);
  const config = testConfig({ sessionPersist: true, dataDir });
  const payload = { version: 1, fingerprint: fingerprint ?? config.instanceId, records };
  fs.writeFileSync(path.join(dataDir, "sessions.json"), JSON.stringify(payload), "utf8");
  return new SessionStore(config, createLogger(config), createMetrics({ enabled: false }));
}

const BASE_INPUT = {
  model: "opencode/big-pickle",
  agent: "build",
  toolsHash: "none",
  permissionProfile: "default",
} as const;

describe("SessionStore", () => {
  it("starts a fresh session when nothing is cached", () => {
    const sessions = store();
    const result = sessions.acquire({ ...BASE_INPUT, messages: [USER_1] });
    expect(result.reused).toBe(false);
    expect(result.pending).toEqual([USER_1]);
    expect(result.reason).toBe("no-record");
  });

  it("reuses a session whose prefix matches and only replays the new turn", () => {
    const sessions = store();
    const first = sessions.acquire({ ...BASE_INPUT, messages: [USER_1] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [USER_1] });

    const second = sessions.acquire({ ...BASE_INPUT, messages: [USER_1, ASSISTANT_1, USER_2] });
    expect(second.reused).toBe(true);
    expect(second.sessionId).toBe("ses_1");
    expect(second.pending).toEqual([USER_2]);
  });

  it("treats a trailing assistant turn as a continuation request", () => {
    const sessions = store();
    const first = sessions.acquire({ ...BASE_INPUT, messages: [USER_1] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [USER_1] });

    const second = sessions.acquire({ ...BASE_INPUT, messages: [USER_1, ASSISTANT_1, USER_2, ASSISTANT_2] });
    expect(second.reused).toBe(true);
    expect(second.pending).toEqual([USER_2, ASSISTANT_2]);
  });

  it("falls back to a fresh session when the prefix changed", () => {
    const sessions = store();
    const committed: InternalMessage[] = [USER_1, ASSISTANT_1];
    const first = sessions.acquire({ ...BASE_INPUT, messages: committed });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: committed });

    const diverged: InternalMessage[] = [USER_1, { role: "assistant", text: "Different answer" }, USER_2];
    const second = sessions.acquire({ ...BASE_INPUT, messages: diverged });
    expect(second.reused).toBe(false);
    expect(second.reason).toBe("prefix-mismatch");
  });

  it("keeps several sessions that share a conversation root", () => {
    const sessions = store();
    const root: InternalMessage[] = [USER_1];
    const branchA: InternalMessage[] = [USER_1, { role: "assistant", text: "A" }];
    const branchB: InternalMessage[] = [USER_1, { role: "assistant", text: "B" }];

    const first = sessions.acquire({ ...BASE_INPUT, messages: root });
    sessions.commit(first.key, "ses_a", { ...BASE_INPUT, messages: branchA });

    const second = sessions.acquire({ ...BASE_INPUT, messages: [USER_1, { role: "assistant", text: "A" }, USER_2] });
    expect(second.reused).toBe(true);
    expect(second.sessionId).toBe("ses_a");

    const third = sessions.acquire({ ...BASE_INPUT, messages: [USER_1, { role: "assistant", text: "B" }, USER_2] });
    expect(third.reused).toBe(false);
    sessions.commit(third.key, "ses_b", { ...BASE_INPUT, messages: branchB });

    // Both branches remain available.
    const fourth = sessions.acquire({ ...BASE_INPUT, messages: [USER_1, { role: "assistant", text: "B" }, USER_2] });
    expect(fourth.reused).toBe(true);
    expect(fourth.sessionId).toBe("ses_b");
  });

  it("counts every reuse of a session on the record", () => {
    const sessions = store();
    const first = sessions.acquire({ ...BASE_INPUT, key: "conversation-1", messages: [USER_1] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [USER_1] });
    // The record was created by the first turn: it has not been reused yet.
    expect(sessions.list()[0]?.reusedCount).toBe(0);

    const turnTwo: InternalMessage[] = [USER_1, ASSISTANT_1, USER_2];
    const second = sessions.acquire({ ...BASE_INPUT, key: "conversation-1", messages: turnTwo });
    expect(second.reused).toBe(true);
    sessions.commit(second.key, "ses_1", { ...BASE_INPUT, messages: turnTwo });
    expect(sessions.list()[0]?.reusedCount).toBe(1);

    const turnThree: InternalMessage[] = [...turnTwo, ASSISTANT_2, { role: "user", text: "And 3+3?" }];
    const third = sessions.acquire({ ...BASE_INPUT, key: "conversation-1", messages: turnThree });
    expect(third.reused).toBe(true);
    sessions.commit(third.key, "ses_1", { ...BASE_INPUT, messages: turnThree });

    // `/admin/sessions` reports this; the old code always answered 0.
    expect(sessions.list()).toHaveLength(1);
    expect(sessions.list()[0]?.reusedCount).toBe(2);
  });

  it("does not reuse a session for another model or agent", () => {
    const sessions = store();
    const first = sessions.acquire({ ...BASE_INPUT, messages: [USER_1] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [USER_1] });

    const otherModel = sessions.acquire({ ...BASE_INPUT, model: "opencode/other", messages: [USER_1, ASSISTANT_1, USER_2] });
    expect(otherModel.reason).toBe("no-record");

    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [USER_1] });
    const otherAgent = sessions.acquire({ ...BASE_INPUT, agent: "plan", messages: [USER_1, ASSISTANT_1, USER_2] });
    expect(otherAgent.reason).toBe("no-record");
  });

  it("does not reuse a session created under another permission profile", () => {
    const sessions = store();
    // An explicit key keeps both turns in the same candidate list, so the profile
    // comparison is what has to reject the reuse. Without a key the profile is
    // part of `deriveKey` and the two turns land under different roots.
    const first = sessions.acquire({ ...BASE_INPUT, key: "conversation-1", messages: [USER_1] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, key: "conversation-1", messages: [USER_1] });

    const bridged = sessions.acquire({
      ...BASE_INPUT,
      key: "conversation-1",
      permissionProfile: "deny-native-tools",
      messages: [USER_1, ASSISTANT_1, USER_2],
    });
    expect(bridged.reused).toBe(false);
    expect(bridged.reason).toBe("permission-profile-changed");
  });

  it("does not reuse a session created for another tool set on an explicit key", () => {
    // `x-conversation-id` bypasses `deriveKey`, so the tool fingerprint has to be
    // compared here as well.
    const sessions = store();
    const first = sessions.acquire({ ...BASE_INPUT, key: "conversation-1", messages: [USER_1] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, key: "conversation-1", messages: [USER_1] });

    const otherTools = sessions.acquire({
      ...BASE_INPUT,
      key: "conversation-1",
      toolsHash: "abc123",
      messages: [USER_1, ASSISTANT_1, USER_2],
    });
    expect(otherTools.reused).toBe(false);
    expect(otherTools.reason).toBe("tool-set-changed");
  });

  it("treats a persisted record without a permission profile as never reusable", () => {
    const now = Date.now();
    const sessions = persistedStore({
      "k:ses_legacy": {
        key: "k",
        sessionId: "ses_legacy",
        model: "opencode/big-pickle",
        agent: "build",
        prefixHash: hashMessages([USER_1]),
        deliveredCount: 1,
        createdAt: now,
        lastUsedAt: now,
        busy: false,
        reusedCount: 0,
      },
    });

    try {
      const restored = sessions.list()[0];
      // The record was written before the field existed: it must not be assumed
      // to match any live profile.
      expect(restored?.permissionProfile).not.toBe(BASE_INPUT.permissionProfile);

      const result = sessions.acquire({
        ...BASE_INPUT,
        key: "k",
        messages: [USER_1, ASSISTANT_1, USER_2],
      });
      expect(result.reused).toBe(false);
      expect(result.reason).toBe("permission-profile-changed");
    } finally {
      sessions.stop();
    }
  });

  it("does not restore a session cache written by another gateway instance", () => {
    const now = Date.now();
    const sessions = persistedStore(
      {
        "k:ses_stale": {
          key: "k",
          sessionId: "ses_stale",
          model: "opencode/big-pickle",
          agent: "build",
          permissionProfile: "default",
          prefixHash: hashMessages([USER_1]),
          deliveredCount: 1,
          createdAt: now,
          lastUsedAt: now,
          busy: false,
          reusedCount: 0,
        },
      },
      "opencode-api-previous-run",
    );

    try {
      // A `ses_*` id is only valid inside the upstream server that created it, so
      // a file left behind by a dead process must not hand one back.
      expect(sessions.list()).toEqual([]);
      const result = sessions.acquire({ ...BASE_INPUT, key: "k", messages: [USER_1, ASSISTANT_1, USER_2] });
      expect(result.reused).toBe(false);
    } finally {
      sessions.stop();
    }
  });

  it("does not restore an unversioned sessions.json left by an earlier version", () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-sessions-"));
    tempDirs.push(dataDir);
    const now = Date.now();
    // The pre-P14 format: a bare map with no fingerprint, which the old loader
    // restored unconditionally.
    fs.writeFileSync(
      path.join(dataDir, "sessions.json"),
      JSON.stringify({
        "k:ses_legacy": {
          key: "k",
          sessionId: "ses_legacy",
          model: "opencode/big-pickle",
          agent: "build",
          prefixHash: hashMessages([USER_1]),
          deliveredCount: 1,
          createdAt: now,
          lastUsedAt: now,
          busy: false,
          reusedCount: 0,
        },
      }),
      "utf8",
    );
    const config = testConfig({ sessionPersist: true, dataDir });
    const sessions = new SessionStore(config, createLogger(config), createMetrics({ enabled: false }));

    try {
      expect(sessions.list()).toEqual([]);
    } finally {
      sessions.stop();
    }
  });

  it("restores its own records and drops them after a restart", () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-sessions-"));
    tempDirs.push(dataDir);

    const persist = (instanceId: string): SessionStore => {
      const config = testConfig({ sessionPersist: true, dataDir, instanceId });
      return new SessionStore(config, createLogger(config), createMetrics({ enabled: false }));
    };

    const first = persist("gateway-run-1");
    const acquired = first.acquire({ ...BASE_INPUT, messages: [USER_1] });
    first.commit(acquired.key, "ses_1", { ...BASE_INPUT, messages: [USER_1] });
    first.stop(); // flushes sessions.json

    // Same instance: the envelope round trip still restores the cache.
    expect(persist("gateway-run-1").list().map((record) => record.sessionId)).toEqual(["ses_1"]);

    // The default instance id embeds the gateway pid, so a restart reads a
    // different fingerprint and must not reuse the previous upstream's id.
    const restarted = persist("gateway-run-2");
    expect(restarted.list()).toEqual([]);
    const result = restarted.acquire({ ...BASE_INPUT, messages: [USER_1, ASSISTANT_1, USER_2] });
    expect(result.reused).toBe(false);
    expect(result.reason).toBe("no-record");
  });

  it("refuses to interleave a busy session", () => {
    const sessions = store();
    const first = sessions.acquire({ ...BASE_INPUT, messages: [USER_1] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [USER_1] });

    const second = sessions.acquire({ ...BASE_INPUT, messages: [USER_1, ASSISTANT_1, USER_2] });
    expect(second.reused).toBe(true);

    // The first request is still running: the conversation key is busy.
    const third = sessions.acquire({ ...BASE_INPUT, messages: [USER_1, ASSISTANT_1, USER_2] });
    expect(third.reused).toBe(false);
    expect(third.reason).toBe("session-busy");
  });

  it("releases the busy flag", () => {
    const sessions = store();
    const first = sessions.acquire({ ...BASE_INPUT, messages: [USER_1] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [USER_1] });
    sessions.acquire({ ...BASE_INPUT, messages: [USER_1, ASSISTANT_1, USER_2] });
    sessions.release(first.key);
    const again = sessions.acquire({ ...BASE_INPUT, messages: [USER_1, ASSISTANT_1, USER_2] });
    expect(again.reused).toBe(true);
  });

  it("uses an explicit conversation key when provided", () => {
    const sessions = store();
    const first = sessions.acquire({ ...BASE_INPUT, key: "conversation-1", messages: [{ role: "user", text: "a" }] });
    expect(first.key).toBe("conversation-1");
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [{ role: "user", text: "a" }] });

    const second = sessions.acquire({
      ...BASE_INPUT,
      key: "conversation-1",
      messages: [{ role: "user", text: "a" }, { role: "assistant", text: "b" }, { role: "user", text: "c" }],
    });
    expect(second.reused).toBe(true);
    expect(second.sessionId).toBe("ses_1");
  });

  it("invalidates a session on demand", () => {
    const sessions = store();
    const first = sessions.acquire({ ...BASE_INPUT, messages: [USER_1] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [USER_1] });
    sessions.invalidate(first.key, "test");
    expect(sessions.size()).toBe(0);
    expect(sessions.acquire({ ...BASE_INPUT, messages: [USER_1, ASSISTANT_1, USER_2] }).reused).toBe(false);
  });

  it("expires idle sessions", () => {
    const sessions = store({ sessionTtlMs: 1 });
    const first = sessions.acquire({ ...BASE_INPUT, messages: [USER_1] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [USER_1] });
    expect(sessions.sweep(Date.now() + 1_000)).toBe(1);
    expect(sessions.size()).toBe(0);
  });

  it("restores only valid persisted records and recovers a missing lastUsedAt", () => {
    const now = Date.now();
    const base = {
      model: "opencode/big-pickle",
      agent: "build",
      prefixHash: "hash",
      createdAt: now,
      busy: false,
      reusedCount: 0,
    };
    const sessions = persistedStore({
      "k-valid:ses_valid": { ...base, key: "k-valid", sessionId: "ses_valid", deliveredCount: 2, lastUsedAt: now },
      // Older records may predate `lastUsedAt`; it must be recovered from
      // `createdAt` instead of leaving an entry that `sweep()` can never expire.
      "k-recovered:ses_recovered": { ...base, key: "k-recovered", sessionId: "ses_recovered", deliveredCount: 1 },
      "k-zero:ses_zero": {
        ...base,
        key: "k-zero",
        sessionId: "ses_zero",
        deliveredCount: 0,
        lastUsedAt: now,
      },
    });

    try {
      const restored = sessions.list();
      expect(restored.map((record) => record.sessionId).sort()).toEqual(["ses_recovered", "ses_valid"]);
      expect(restored.find((record) => record.sessionId === "ses_recovered")?.lastUsedAt).toBe(now);
      expect(sessions.size()).toBe(2);

      expect(sessions.sweep(now + 3_600_000)).toBe(2);
      expect(sessions.size()).toBe(0);
    } finally {
      sessions.stop();
    }
  });

  it("rejects a persisted record whose deliveredCount is not a safe integer (I-04)", () => {
    const now = Date.now();
    const base = {
      model: "opencode/big-pickle",
      agent: "build",
      prefixHash: "hash",
      createdAt: now,
      busy: false,
      reusedCount: 0,
      lastUsedAt: now,
    };
    const sessions = persistedStore({
      "k-fraction:ses_fraction": {
        ...base,
        key: "k-fraction",
        sessionId: "ses_fraction",
        deliveredCount: 1.5,
      },
      "k-valid:ses_valid": { ...base, key: "k-valid", sessionId: "ses_valid", deliveredCount: 1 },
    });

    try {
      // `slice(1.5)` truncates while `hashFeedRange()` walks whole messages, so a
      // fractional count makes the two halves of the prefix check disagree.
      expect(sessions.list().map((record) => record.sessionId)).toEqual(["ses_valid"]);
      expect(sessions.size()).toBe(1);
    } finally {
      sessions.stop();
    }
  });

  it("warns when a persisted session file is corrupt instead of treating it as absent (I-04)", () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-sessions-"));
    tempDirs.push(dataDir);
    const config = testConfig({ sessionPersist: true, dataDir });
    fs.writeFileSync(path.join(dataDir, "sessions.json"), "{not json", "utf8");
    const log = createLogger(config);
    const warn = vi.spyOn(log, "warn");

    const sessions = new SessionStore(config, log, createMetrics({ enabled: false }));

    try {
      expect(warn).toHaveBeenCalled();
      expect(sessions.size()).toBe(0);
    } finally {
      sessions.stop();
      warn.mockRestore();
    }
  });

  it("evicts the least recently used session past the limit", () => {
    const sessions = store({ sessionMaxEntries: 2 });
    for (const id of ["a", "b", "c"]) {
      const key = `key-${id}`;
      sessions.commit(key, `ses_${id}`, { ...BASE_INPUT, messages: [{ role: "user", text: id }] });
    }
    expect(sessions.size()).toBe(2);
    expect(sessions.list().map((record) => record.sessionId)).not.toContain("ses_a");
  });

  it("evicts the oldest session, not the one just committed, when timestamps differ", () => {
    // With equal timestamps the stable sort happens to hand `pop()` the oldest
    // record, which hid an inverted eviction order: the newest session was the
    // one dropped. Distinct timestamps make the order explicit.
    vi.useFakeTimers();
    try {
      const sessions = store({ sessionMaxEntries: 2 });
      for (const [at, id] of [
        [1_000, "a"],
        [2_000, "b"],
        [3_000, "c"],
      ] as const) {
        vi.setSystemTime(at);
        sessions.commit(`key-${id}`, `ses_${id}`, { ...BASE_INPUT, messages: [{ role: "user", text: id }] });
      }

      const ids = sessions.list().map((record) => record.sessionId);
      expect(ids).toContain("ses_c");
      expect(ids).not.toContain("ses_a");
      sessions.stop();
    } finally {
      vi.useRealTimers();
    }
  });

  it("keeps size() correct when a root drops its oldest candidates", () => {
    // `MAX_CANDIDATES_PER_ROOT` trims the bucket inside `commit()`; those drops
    // must decrement the same counter as every other removal, or `size()`,
    // `clear()` and the eviction pre-check all work from an inflated number.
    const sessions = store();
    for (const id of ["1", "2", "3", "4", "5", "6"]) {
      sessions.commit("root", `ses_${id}`, { ...BASE_INPUT, messages: [{ role: "user", text: id }] });
    }

    expect(sessions.list()).toHaveLength(4);
    expect(sessions.size()).toBe(4);
    expect(sessions.clear()).toBe(4);
  });

  it("does not evict a busy session when a conversation root overflows", () => {
    // `commit()` trimmed the bucket with `pop()` without looking at `busy`, so a
    // fifth commit evicted the oldest record even while it was serving an
    // in-flight turn — and the eviction hook deletes that upstream session,
    // failing the turn that owns it. The global cap already skips busy records
    // (`#oldestEvictable()`); the per-root trim must do the same and leave the
    // bucket above `MAX_CANDIDATES_PER_ROOT` until a turn releases.
    const sessions = store();
    const evicted: string[] = [];
    sessions.onEvict((sessionId) => evicted.push(sessionId));

    const conversation: InternalMessage[] = Array.from({ length: 5 }, (_, index) => ({
      role: "user",
      text: `turn ${index}`,
    }));
    for (const [index, count] of [1, 2, 3, 4].entries()) {
      sessions.commit("root", `ses_${index}`, { ...BASE_INPUT, messages: conversation.slice(0, count) });
    }

    // Four acquires of the same conversation turn each candidate busy in turn:
    // `acquire()` skips the record that is already running and takes the next
    // matching prefix.
    const busy: string[] = [];
    for (let attempt = 0; attempt < 4; attempt += 1) {
      const result = sessions.acquire({ ...BASE_INPUT, key: "root", messages: conversation });
      expect(result.reused).toBe(true);
      if (result.sessionId !== undefined) busy.push(result.sessionId);
    }
    expect(new Set(busy).size).toBe(4);

    // The fifth commit overflows the bucket while every candidate is busy.
    sessions.commit("root", "ses_5", { ...BASE_INPUT, messages: conversation });

    expect(evicted).toEqual([]);
    expect(sessions.list()).toHaveLength(5);
    for (const sessionId of busy) {
      expect(sessions.list().map((record) => record.sessionId)).toContain(sessionId);
    }
  });

  it("trims the root back to its cap once every busy turn has released (B-17)", () => {
    const sessions = store();
    const evicted: string[] = [];
    sessions.onEvict((sessionId) => evicted.push(sessionId));

    const conversation: InternalMessage[] = Array.from({ length: 5 }, (_, index) => ({
      role: "user",
      text: `turn ${index}`,
    }));
    for (const [index, count] of [1, 2, 3, 4].entries()) {
      sessions.commit("root", `ses_${index}`, { ...BASE_INPUT, messages: conversation.slice(0, count) });
    }
    const busy: string[] = [];
    for (let attempt = 0; attempt < 4; attempt += 1) {
      const result = sessions.acquire({ ...BASE_INPUT, key: "root", messages: conversation });
      expect(result.reused).toBe(true);
      if (result.sessionId !== undefined) busy.push(result.sessionId);
    }
    sessions.commit("root", "ses_5", { ...BASE_INPUT, messages: conversation });
    expect(sessions.list()).toHaveLength(5);
    expect(evicted).toEqual([]);

    // Each finished turn releases its record. The last release must trim the
    // bucket the committer deliberately left above the cap.
    for (const sessionId of busy) sessions.release("root", sessionId);
    sessions.release("root", "ses_5");

    expect(sessions.list()).toHaveLength(4);
    expect(sessions.size()).toBe(4);
    expect(evicted).toHaveLength(1);
    // The newest commit survives; the trim drops the least recently used idle
    // record, which here is the first turn to release.
    expect(sessions.list().map((record) => record.sessionId)).toContain("ses_5");
  });

  it("calls the eviction hook", () => {
    const sessions = store();
    const evicted: string[] = [];
    sessions.onEvict((sessionId) => evicted.push(sessionId));
    sessions.commit("k", "ses_x", { ...BASE_INPUT, messages: [USER_1] });
    sessions.clear();
    expect(evicted).toEqual(["ses_x"]);
  });

  it("keeps size() correct across commit, release, invalidate, sweep and clear", () => {
    // `size()` is now a private counter, so every mutation path that adds or
    // drops a record has to update it: a missed path makes the cache grow
    // without ever reaching the eviction pre-check.
    const sessions = store();
    const message = (text: string): InternalMessage[] => [{ role: "user", text }];

    sessions.commit("k1", "ses_1", { ...BASE_INPUT, messages: message("one") });
    sessions.commit("k1", "ses_2", { ...BASE_INPUT, messages: message("two") });
    sessions.commit("k2", "ses_3", { ...BASE_INPUT, messages: message("three") });
    expect(sessions.size()).toBe(3);

    // release(keep = true) keeps the record.
    sessions.release("k1", "ses_1");
    expect(sessions.size()).toBe(3);

    // release(keep = false) drops it (the failed-turn path).
    sessions.release("k1", "ses_2", false);
    expect(sessions.size()).toBe(2);

    sessions.invalidate("k2", "test");
    expect(sessions.size()).toBe(1);

    // A sweep that expires nothing must not change the counter either.
    expect(sessions.sweep()).toBe(0);
    expect(sessions.size()).toBe(1);

    sessions.clear();
    expect(sessions.size()).toBe(0);
  });

  it("keeps size() correct when sweep drops a subset of the candidates", () => {
    const sessions = store({ sessionTtlMs: 10 });
    sessions.commit("k", "ses_old", { ...BASE_INPUT, messages: [{ role: "user", text: "old" }] });
    sessions.commit("k", "ses_new", { ...BASE_INPUT, messages: [{ role: "user", text: "new" }] });
    expect(sessions.size()).toBe(2);

    // Only one of the two candidates of the bucket is idle past the TTL, so the
    // bucket survives with one record: the counter must follow the bucket rather
    // than the whole key.
    const older = sessions.list().find((record) => record.sessionId === "ses_old");
    if (!older) throw new Error("expected the old record to be cached");
    older.lastUsedAt = Date.now() - 60_000;

    expect(sessions.sweep()).toBe(1);
    expect(sessions.size()).toBe(1);
    expect(sessions.list().map((record) => record.sessionId)).toEqual(["ses_new"]);
  });

  it("counts the records restored from disk", () => {
    const now = Date.now();
    const sessions = persistedStore({
      "k:ses_1": {
        key: "k",
        sessionId: "ses_1",
        model: "opencode/big-pickle",
        agent: "build",
        permissionProfile: "default",
        prefixHash: hashMessages([USER_1]),
        deliveredCount: 1,
        createdAt: now,
        lastUsedAt: now,
        busy: false,
        reusedCount: 0,
      },
    });

    try {
      expect(sessions.size()).toBe(1);
    } finally {
      sessions.stop();
    }
  });

  it("delivers evictions performed during the load-time trim", () => {
    // `#load()` trims an over-cap persisted file during construction, i.e. before
    // the host can call `onEvict()`. Those ids used to be dropped silently, so the
    // upstream session they named was never deleted and accumulated on a pinned
    // instance.
    const now = Date.now();
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-sessions-"));
    tempDirs.push(dataDir);
    const config = testConfig({ sessionPersist: true, dataDir, sessionMaxEntries: 1 });
    const record = (key: string, sessionId: string, at: number): Record<string, unknown> => ({
      key,
      sessionId,
      model: "opencode/big-pickle",
      agent: "build",
      permissionProfile: "default",
      prefixHash: hashMessages([USER_1]),
      deliveredCount: 1,
      createdAt: at,
      lastUsedAt: at,
      busy: false,
      reusedCount: 0,
    });
    fs.writeFileSync(
      path.join(dataDir, "sessions.json"),
      JSON.stringify({
        version: 1,
        fingerprint: config.instanceId,
        records: {
          "k-1:ses_old": record("k-1", "ses_old", now),
          "k-2:ses_keep": record("k-2", "ses_keep", now + 1),
        },
      }),
      "utf8",
    );

    const capped = new SessionStore(config, createLogger(config), createMetrics({ enabled: false }));
    const evicted: string[] = [];
    capped.onEvict((sessionId) => evicted.push(sessionId));
    try {
      // The cap of 1 forced a trim during construction, and attaching the handler
      // afterwards must still deliver it.
      expect(capped.size()).toBe(1);
      expect(evicted).toHaveLength(1);
      expect(evicted[0]).toMatch(/^ses_/);
    } finally {
      capped.stop();
    }
  });

  it("does not traverse the cache to answer size() or to pre-check eviction", () => {
    const sessions = store({ sessionMaxEntries: 500 });
    sessions.commit("k", "ses_1", { ...BASE_INPUT, messages: [USER_1] });

    const listSpy = vi.spyOn(sessions, "list");
    expect(sessions.size()).toBe(1);
    expect(listSpy).not.toHaveBeenCalled();

    // Under the cap, `commit()` must not flatten and sort the whole cache.
    for (let index = 0; index < 400; index += 1) {
      sessions.commit(`key-${index}`, `ses_${index}`, {
        ...BASE_INPUT,
        messages: [{ role: "user", text: `message ${index}` }],
      });
    }
    expect(listSpy).not.toHaveBeenCalled();
    listSpy.mockRestore();
  });

  it("still evicts past the cap and calls the eviction hook once per dropped session", () => {
    const sessions = store({ sessionMaxEntries: 3 });
    const evicted: string[] = [];
    sessions.onEvict((sessionId) => evicted.push(sessionId));

    for (const id of ["a", "b", "c", "d", "e"]) {
      sessions.commit(`key-${id}`, `ses_${id}`, {
        ...BASE_INPUT,
        messages: [{ role: "user", text: id }],
      });
    }

    expect(sessions.size()).toBe(3);
    expect(evicted).toEqual(["ses_a", "ses_b"]);
    expect(sessions.list().map((record) => record.sessionId)).not.toContain("ses_a");
  });

  it("can be disabled entirely", () => {
    const sessions = store({ sessionCacheEnabled: false });
    const first = sessions.acquire({ ...BASE_INPUT, messages: [USER_1] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [USER_1] });
    const second = sessions.acquire({ ...BASE_INPUT, messages: [USER_1, ASSISTANT_1, USER_2] });
    expect(second.reused).toBe(false);
    expect(second.reason).toBe("cache-disabled");
  });

  it("publishes the gauges without flattening and sorting the whole cache", async () => {
    const metrics = createMetrics({ enabled: false });
    const config = testConfig({ sessionPersist: false, sessionMaxEntries: 500 });
    const sessions = new SessionStore(config, createLogger(config), metrics);

    for (let index = 0; index < 500; index += 1) {
      sessions.commit(`key-${index}`, `ses_${index}`, {
        ...BASE_INPUT,
        messages: [{ role: "user", text: `message ${index}` }],
      });
    }

    // `list()` flattens every bucket and sorts by `lastUsedAt`; `#publishGauges()`
    // ran it on every mutation to count one integer.
    const listSpy = vi.spyOn(sessions, "list");
    sessions.release("key-0", "ses_0");
    expect(listSpy).not.toHaveBeenCalled();
    listSpy.mockRestore();

    const json = (await metrics.registry.getMetricsAsJSON()) as unknown as Array<{
      name: string;
      values?: Array<{ labels?: Record<string, string>; value: number }>;
    }>;
    const cache = json.find((entry) => entry.name === "opencode_api_session_cache_entries");
    const valueOf = (state: string): number | undefined =>
      cache?.values?.find((value) => value.labels?.["state"] === state)?.value;
    expect(valueOf("entries")).toBe(500);
    expect(valueOf("busy")).toBe(0);
  });
});

describe("key derivation", () => {
  const base = { model: "m", agent: "build", toolsHash: "none", permissionProfile: "default", messages: [USER_1] };

  it("is stable for the same conversation root", () => {
    const a = deriveKey({ ...base, messages: [USER_1, ASSISTANT_1, USER_2] });
    const b = deriveKey({ ...base, messages: [USER_1, ASSISTANT_1] });
    expect(a).toBe(b);
  });

  it("changes with the model, agent, tools, permission profile or conversation root", () => {
    expect(deriveKey(base)).not.toBe(deriveKey({ ...base, model: "n" }));
    expect(deriveKey(base)).not.toBe(deriveKey({ ...base, agent: "plan" }));
    expect(deriveKey(base)).not.toBe(deriveKey({ ...base, toolsHash: "abc" }));
    expect(deriveKey(base)).not.toBe(deriveKey({ ...base, permissionProfile: "deny-native-tools" }));
    expect(deriveKey(base)).not.toBe(deriveKey({ ...base, messages: [{ role: "user", text: "different" }] }));
  });
});

describe("hashing helpers", () => {
  it("hashes messages deterministically", () => {
    expect(hashMessages([USER_1])).toBe(hashMessages([{ role: "user", text: "Hello" }]));
    expect(hashMessages([USER_1])).not.toBe(hashMessages([USER_2]));
  });

  it("hashes tools independently of declaration order", () => {
    const a: ToolDefinition = { name: "a", parameters: {} };
    const b: ToolDefinition = { name: "b", parameters: {} };
    expect(hashTools([a, b])).toBe(hashTools([b, a]));
    expect(hashTools([])).toBe("none");
    expect(hashTools([a])).not.toBe(hashTools([b]));
  });

  it("orders tool names by code unit so the digest cannot depend on the host locale", () => {
    // `localeCompare` sorts ["Bash", "apple"] as ["apple", "Bash"] under English
    // collation but ["Bash", "apple"] by code unit, and the digest is persisted in
    // `sessions.json`, so a locale/ICU difference silently invalidated the cache.
    const upper: ToolDefinition = { name: "Bash", parameters: {} };
    const lower: ToolDefinition = { name: "apple", parameters: {} };

    expect(hashTools([upper, lower])).toBe(hashTools([lower, upper]));
    // The digest is asserted against the code-unit order explicitly, so a
    // comparator change cannot pass by merely being order-independent.
    const codeUnitSorted = [
      { name: "Bash", description: "", parameters: {} },
      { name: "apple", description: "", parameters: {} },
    ];
    const expected = createHash("sha256").update(JSON.stringify(codeUnitSorted)).digest("hex").slice(0, 16);
    expect(hashTools([upper, lower])).toBe(expected);
  });
});

describe("session persistence debounce", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("saves once per window under a sustained burst instead of never", () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-sessions-"));
    tempDirs.push(dataDir);
    const config = testConfig({ sessionPersist: true, dataDir });
    const sessions = new SessionStore(config, createLogger(config), createMetrics({ enabled: false }));
    const target = path.join(dataDir, "sessions.json");

    try {
      // Every commit used to clear and restart the 1 s timer, so a burst that
      // keeps mutating the cache meant the write never happened while traffic
      // lasted: the whole cache then landed as one synchronous burst.
      for (let index = 0; index < 100; index += 1) {
        sessions.commit(`key-${index}`, `ses_${index}`, {
          ...BASE_INPUT,
          messages: [{ role: "user", text: `message ${index}` }],
        });
      }
      expect(fs.existsSync(target)).toBe(false);

      vi.advanceTimersByTime(1_000);
      expect(fs.existsSync(target)).toBe(true);

      const written = JSON.parse(fs.readFileSync(target, "utf8")) as { records: Record<string, unknown> };
      expect(Object.keys(written.records)).toHaveLength(100);
    } finally {
      sessions.stop();
    }
  });

  it("still persists synchronously on stop()", () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-sessions-"));
    tempDirs.push(dataDir);
    const config = testConfig({ sessionPersist: true, dataDir });
    const sessions = new SessionStore(config, createLogger(config), createMetrics({ enabled: false }));

    sessions.commit("k", "ses_stop", { ...BASE_INPUT, messages: [USER_1] });
    sessions.stop();

    const written = JSON.parse(fs.readFileSync(path.join(dataDir, "sessions.json"), "utf8")) as {
      records: Record<string, unknown>;
    };
    expect(Object.keys(written.records)).toHaveLength(1);
  });

  it("replaces sessions.json atomically through a temporary file in dataDir (I-04)", () => {
    const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "opencode-sessions-"));
    tempDirs.push(dataDir);
    const config = testConfig({ sessionPersist: true, dataDir });
    const rename = vi.spyOn(fs, "renameSync");
    const sessions = new SessionStore(config, createLogger(config), createMetrics({ enabled: false }));

    try {
      sessions.commit("k", "ses_atomic", { ...BASE_INPUT, messages: [USER_1] });
      sessions.stop();

      expect(rename).toHaveBeenCalled();
      const call = rename.mock.calls.at(-1);
      expect(call).toBeDefined();
      const [from, to] = call as [fs.PathLike, fs.PathLike];
      expect(path.dirname(String(from))).toBe(dataDir);
      expect(String(to)).toBe(path.join(dataDir, "sessions.json"));
      expect(fs.readdirSync(dataDir).filter((name) => name.endsWith(".tmp"))).toEqual([]);
      const written = JSON.parse(fs.readFileSync(path.join(dataDir, "sessions.json"), "utf8")) as {
        records: Record<string, unknown>;
      };
      expect(Object.keys(written.records)).toHaveLength(1);
    } finally {
      sessions.stop();
      rename.mockRestore();
    }
  });
});

describe("message serialisation", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("serialises each message object at most once across one acquire() and commit() pair", () => {
    const sessions = store();
    const shared: InternalMessage = { role: "user", text: "Hello" };
    const branch: InternalMessage = { role: "user", text: "What is 2+2?" };
    const assistant: InternalMessage = { role: "assistant", text: "4" };
    // The base64 payload stands in for an attachment: serialising it three times
    // per turn was the cost this avoids.
    const media: InternalMessage = {
      role: "user",
      text: "look",
      attachments: [{ data: "A".repeat(200_000), mime: "image/png", kind: "image" }],
    };

    const first = sessions.acquire({ ...BASE_INPUT, messages: [shared, media] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [shared, media] });

    // Turn two resends the root turn and adds one user turn. `acquire()` hashes
    // the delivered prefix and `commit()` hashes the whole conversation; before
    // the fix each hashed `JSON.stringify(messages)` from scratch.
    const json = vi.spyOn(JSON, "stringify");
    const second = sessions.acquire({ ...BASE_INPUT, messages: [shared, media, assistant, branch] });
    expect(second.reused).toBe(true);
    sessions.commit(second.key, "ses_1", { ...BASE_INPUT, messages: [shared, media, assistant, branch] });
    const observed = json.mock.calls.map((call) => call[0]);
    json.mockRestore();

    const isMessage = (value: unknown): value is InternalMessage =>
      typeof value === "object" && value !== null && !Array.isArray(value) && "role" in value;

    // `shared` and `media` were already serialised while turn one was committed,
    // so the fixed code serialises only the two new messages of this turn, even
    // though both hashes traverse the whole conversation.
    const messages = observed.filter(isMessage);
    expect(messages).toHaveLength(2);
    expect(new Set(messages).size).toBe(messages.length);
    expect(messages).toContain(branch);
    expect(messages).toContain(assistant);
    expect(messages).not.toContain(shared);
    expect(messages).not.toContain(media);

    // The array form is assembled from the memoised parts instead of being
    // stringified as a whole, so the second turn costs no array serialisation.
    const arrays = observed.filter((value) => Array.isArray(value));
    expect(arrays).toHaveLength(0);
  });

  it("hashes byte-identically to the un-memoised JSON serialisation", () => {
    const messages: InternalMessage[] = [
      { role: "user", text: "Hello", attachments: [{ data: "QUJD", mime: "image/png", kind: "image" }] },
      { role: "assistant", text: "Hi", toolCalls: [{ id: "call_1", name: "lookup", arguments: "{}" }] },
    ];
    const beforeFix = createHash("sha256").update(JSON.stringify(messages)).digest("hex");

    expect(hashMessages(messages)).toBe(beforeFix);
    // `deriveKey()` folds the root message into its own payload; the memoised
    // serialisation must not change the key it derives.
    const rootInput = {
      model: "opencode/big-pickle",
      agent: "build",
      toolsHash: "none",
      permissionProfile: "default",
      messages,
    };
    const rootKey = createHash("sha256")
      .update(
        JSON.stringify({
          model: rootInput.model,
          agent: rootInput.agent,
          variant: null,
          tools: rootInput.toolsHash,
          permissions: rootInput.permissionProfile,
          root: messages[0],
        }),
      )
      .digest("hex")
      .slice(0, 32);
    expect(deriveKey(rootInput)).toBe(rootKey);
    expect(hashMessages([messages[0] as InternalMessage])).toBe(
      createHash("sha256").update(JSON.stringify([messages[0]])).digest("hex"),
    );
  });

  it("verifies every candidate prefix from a single hashing pass", () => {
    // The bug: `acquire()` joined and re-hashed one candidate's prefix at a time,
    // so a conversation under the full `MAX_CANDIDATES_PER_ROOT` records was
    // re-serialised once per candidate. With base64 media that is megabytes of
    // avoidable copying per turn on the request path.
    const sessions = store();
    const conversation: InternalMessage[] = Array.from({ length: 12 }, (_, index) => ({
      role: index % 2 === 0 ? "user" : "assistant",
      text: `turn ${index}`,
    }));
    const first = sessions.acquire({ ...BASE_INPUT, messages: [conversation[0] as InternalMessage] });
    for (const [index, count] of [2, 4, 6, 8].entries()) {
      sessions.commit(first.key, `ses_${index}`, {
        ...BASE_INPUT,
        messages: conversation.slice(0, count),
      });
    }

    // Only what a caller would really hash: the prefix append cost is already
    // pinned by the memoisation test above.
    sessionHashStats.serialisedCharacters = 0;
    const result = sessions.acquire({ ...BASE_INPUT, messages: conversation });
    // The longest delivered prefix is 8 messages; the shorter candidates reuse
    // digests taken from the same stream instead of re-serialising 2+4+6+8.
    const hashed = conversation
      .slice(0, 8)
      .reduce((total, message) => total + JSON.stringify(message).length, 0);

    expect(result.reused).toBe(true);
    expect(result.sessionId).toBe("ses_3");
    expect(sessionHashStats.serialisedCharacters).toBe(hashed);
  });
});
