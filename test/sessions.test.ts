import { describe, expect, it } from "vitest";
import { createLogger } from "../src/logger.js";
import { createMetrics } from "../src/metrics/registry.js";
import { SessionStore, deriveKey, hashMessages, hashTools } from "../src/upstream/sessions.js";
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

const BASE_INPUT = { model: "opencode/big-pickle", agent: "build", toolsHash: "none" } as const;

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

  it("evicts the least recently used session past the limit", () => {
    const sessions = store({ sessionMaxEntries: 2 });
    for (const id of ["a", "b", "c"]) {
      const key = `key-${id}`;
      sessions.commit(key, `ses_${id}`, { ...BASE_INPUT, messages: [{ role: "user", text: id }] });
    }
    expect(sessions.size()).toBe(2);
    expect(sessions.list().map((record) => record.sessionId)).not.toContain("ses_a");
  });

  it("calls the eviction hook", () => {
    const sessions = store();
    const evicted: string[] = [];
    sessions.onEvict((sessionId) => evicted.push(sessionId));
    sessions.commit("k", "ses_x", { ...BASE_INPUT, messages: [USER_1] });
    sessions.clear();
    expect(evicted).toEqual(["ses_x"]);
  });

  it("can be disabled entirely", () => {
    const sessions = store({ sessionCacheEnabled: false });
    const first = sessions.acquire({ ...BASE_INPUT, messages: [USER_1] });
    sessions.commit(first.key, "ses_1", { ...BASE_INPUT, messages: [USER_1] });
    const second = sessions.acquire({ ...BASE_INPUT, messages: [USER_1, ASSISTANT_1, USER_2] });
    expect(second.reused).toBe(false);
    expect(second.reason).toBe("cache-disabled");
  });
});

describe("key derivation", () => {
  it("is stable for the same conversation root", () => {
    const a = deriveKey({ model: "m", agent: "build", toolsHash: "none", messages: [USER_1, ASSISTANT_1, USER_2] });
    const b = deriveKey({ model: "m", agent: "build", toolsHash: "none", messages: [USER_1, ASSISTANT_1] });
    expect(a).toBe(b);
  });

  it("changes with the model, agent, tools or conversation root", () => {
    const base = { model: "m", agent: "build", toolsHash: "none", messages: [USER_1] };
    expect(deriveKey(base)).not.toBe(deriveKey({ ...base, model: "n" }));
    expect(deriveKey(base)).not.toBe(deriveKey({ ...base, agent: "plan" }));
    expect(deriveKey(base)).not.toBe(deriveKey({ ...base, toolsHash: "abc" }));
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
});