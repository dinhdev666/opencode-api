/**
 * Test helpers: an `AppContext` whose upstream is fully scripted.
 *
 * Unit tests never touch a live OpenCode server; they script the normalised
 * `CompletionEvent` stream instead, which is exactly what the surface adapters
 * consume.
 */
import { loadConfig, resetConfigCache, type Config } from "../../src/config.js";
import type { AppContext, CompletionRunner } from "../../src/context.js";
import { createLogger } from "../../src/logger.js";
import { createMetrics } from "../../src/metrics/registry.js";
import { DrainController } from "../../src/http/drain.js";
import { UsageLedger } from "../../src/usage/ledger.js";
import { TurnRegistry } from "../../src/upstream/turns.js";
import {
  EMPTY_USAGE,
  type CompletionEvent,
  type InternalRequest,
  type NativeToolActivity,
  type Usage,
} from "../../src/types/internal.js";
import type { OpencodeModelInfo } from "../../src/types/opencode.js";
import { OpencodeClient } from "../../src/upstream/client.js";
import { EventHub } from "../../src/upstream/events.js";
import { ModelRegistry } from "../../src/upstream/models.js";
import { UpstreamProcess } from "../../src/upstream/process.js";
import { SessionStore } from "../../src/upstream/sessions.js";

export interface TestContextOptions {
  config?: Partial<Config>;
  models?: OpencodeModelInfo[];
  /** Produce the event stream for a request. */
  script?: (request: InternalRequest) => CompletionEvent[] | Promise<CompletionEvent[]>;
  /** Observe requests that reach the completion runner. */
  onRun?: (request: InternalRequest) => void;
}

/** Configuration with test-friendly defaults (no real keys required). */
export function testConfig(overrides: Partial<Config> = {}): Config {
  resetConfigCache();
  return loadConfig({
    apiKeys: ["test-key"],
    usingDefaultApiKey: false,
    allowNoAuth: false,
    upstreamAutostart: false,
    logLevel: "silent",
    logPretty: false,
    metricsEnabled: false,
    dataDir: process.cwd(),
    workdir: process.cwd(),
    sessionCacheEnabled: true,
    ...overrides,
  } as Partial<Config>);
}

/** Model catalogue mirroring a default OpenCode 2.3.2 installation. */
/**
 * Release timestamp every default catalogue entry reports.
 *
 * A fixed value, not `0`: `releasedSeconds()` falls back to the current second
 * when upstream reports no release time, so a `created` derived from the clock
 * made two renders of the same fixture differ whenever the requests straddled a
 * second boundary. `test/regressions.test.ts` covers that fallback explicitly.
 */
const DEFAULT_RELEASED_MS = 1_792_195_200_000;

export function defaultModels(): OpencodeModelInfo[] {
  const make = (
    id: string,
    name: string,
    input: string[],
    variants: string[],
    context = 200_000,
  ): OpencodeModelInfo => ({
    id,
    modelID: id,
    providerID: "opencode",
    canonical: "opencode",
    type: "chat",
    name,
    capabilities: { tools: true, input, output: ["text"], temperature: true },
    variants: variants.map((variant) => ({ id: variant })),
    time: { released: DEFAULT_RELEASED_MS },
    cost: [],
    status: "active",
    enabled: true,
    limit: { context, output: 8192 },
  });

  return [
    make("big-pickle", "Big Pickle", ["text"], []),
    make("deepseek-v4.1-flash-free", "DeepSeek V4.1 Flash Free", ["text", "image"], ["low", "high", "max"]),
    make("seaglass-alpha-free", "Seaglass Alpha Free", ["text"], ["minimal", "low", "medium", "high", "xhigh", "max"], 1_048_576),
    make("hy4-flash-free", "Hy4 flash Free", ["text", "image"], ["none", "high"], 1_048_576),
    make("mimo-v2.6-flash-free", "MiMo-V2.6-Flash Free", ["text", "image", "audio", "video"], []),
  ];
}

export function createTestContext(options: TestContextOptions = {}): AppContext {
  const config = options.config ? testConfig(options.config) : testConfig();
  const log = createLogger(config);
  const metrics = createMetrics({ enabled: false });

  const catalogModels = options.models ?? defaultModels();
  const client = {
    listModels: async () => catalogModels,
    listProviders: async () => [
      { id: "opencode", name: "OpenCode", activation: "enabled", package: "@opencode/ai/providers/openai-compatible" },
    ],
    listAgents: async () => [
      { id: "build", name: "Build", mode: "primary", hidden: false, request: {} },
      { id: "plan", name: "Plan", mode: "primary", hidden: false, request: {} },
    ],
  } as unknown as OpencodeClient;

  const upstream = {
    resolve: async () => ({ url: "http://127.0.0.1:1", password: "test", source: "env" as const }),
    status: () => ({ ready: true, source: "env" as const, url: "http://127.0.0.1:1" }),
    invalidate: async () => undefined,
    stop: async () => undefined,
    markStale: () => undefined,
  } as unknown as UpstreamProcess;

  const models = new ModelRegistry(client, config, log);
  const events = new EventHub(upstream, config, log, metrics);
  const sessions = new SessionStore(config, log, metrics);
  const drain = new DrainController();
  const usage = new UsageLedger();
  const turns = new TurnRegistry();

  const runner: CompletionRunner = {
    run: async function* (request: InternalRequest): AsyncGenerator<CompletionEvent> {
      options.onRun?.(request);
      const eventsToEmit = (await options.script?.(request)) ?? defaultScript(request);
      for (const event of eventsToEmit) yield event;
    },
    collect: async (request: InternalRequest) => {
      options.onRun?.(request);
      const eventsToEmit = (await options.script?.(request)) ?? defaultScript(request);
      return aggregate(request, eventsToEmit);
    },
  };

  return { config, log, metrics, upstream, client, events, models, sessions, drain, usage, turns, completion: runner };
}

/** Default scripted turn: a short text answer with usage. */
export function defaultScript(request: InternalRequest): CompletionEvent[] {
  const usage: Usage = { ...EMPTY_USAGE, inputTokens: 12, outputTokens: 4, totalTokens: 16 };
  return [
    { kind: "start", sessionId: "ses_test", messageId: "msg_test", model: request.model, agent: "build", reusedSession: false, reasoningEnabled: false },
    { kind: "text_delta", text: "Hello", ordinal: 0 },
    { kind: "text_delta", text: " world", ordinal: 0 },
    { kind: "usage", usage },
    { kind: "end", finishReason: "stop", usage, messageId: "msg_test" },
  ];
}

/**
 * Aggregate a scripted event list the same way `collectCompletion` does.
 *
 * The cases mirror `collectCompletion()` field for field: the helper used to
 * drop `native_tool`, `agent`, `model` and `note`, so every buffered adapter
 * test bypassed the real collector and the buffered
 * `x_opencode.native_tool_calls` path was never exercised.
 */
export function aggregate(request: InternalRequest, events: CompletionEvent[]) {
  const result = {
    text: "",
    reasoning: "",
    calls: [] as { id: string; name: string; arguments: string }[],
    finishReason: "stop" as const,
    usage: { ...EMPTY_USAGE },
    sessionId: "",
    messageId: "",
    model: request.model,
    agent: "build",
    variant: undefined as string | undefined,
    reasoningEnabled: false,
    reusedSession: false,
    nativeTools: [] as NativeToolActivity[],
    note: undefined as string | undefined,
    cost: undefined as number | undefined,
    outputOrder: [] as Array<"text" | "reasoning">,
    fallbackFrom: undefined as string | undefined,
    fallbackAttempts: undefined as number | undefined,
  };
  let sawText = false;
  let sawReasoning = false;
  for (const event of events) {
    switch (event.kind) {
      case "start":
        result.sessionId = event.sessionId;
        result.messageId = event.messageId;
        result.model = event.model;
        result.agent = event.agent ?? result.agent;
        result.variant = event.variant;
        result.reasoningEnabled = event.reasoningEnabled;
        result.reusedSession = event.reusedSession;
        result.note = event.note;
        result.fallbackFrom = event.fallbackFrom;
        result.fallbackAttempts = event.fallbackAttempts;
        break;
      case "text_delta":
        if (event.text.length > 0 && !sawText) {
          sawText = true;
          result.outputOrder.push("text");
        }
        result.text += event.text;
        break;
      case "text_end":
        // Mirrors `collectCompletion`: a consolidated `text_end` is adopted only
        // when it is longer than what the deltas produced, so a text_end-only
        // turn is scriptable without changing any delta-based expectation.
        if (event.text.length > result.text.length) {
          if (!sawText) {
            sawText = true;
            result.outputOrder.push("text");
          }
          result.text = event.text;
        }
        break;
      case "reasoning_delta":
        if (event.text.length > 0 && !sawReasoning) {
          sawReasoning = true;
          result.outputOrder.push("reasoning");
        }
        result.reasoning += event.text;
        break;
      case "reasoning_end":
        if (event.text.length > result.reasoning.length) {
          if (!sawReasoning) {
            sawReasoning = true;
            result.outputOrder.push("reasoning");
          }
          result.reasoning = event.text;
        }
        break;
      case "tool_calls":
        result.calls.push(...event.calls);
        break;
      case "native_tool":
        result.nativeTools.push(event.activity);
        break;
      case "usage":
        result.usage = event.usage;
        break;
      case "end":
        result.finishReason = event.finishReason as never;
        result.usage = event.usage;
        // Mirror `collectCompletion`: the terminal event carries the upstream
        // assistant message id, which the surfaces use for thinking signatures.
        result.messageId = event.messageId || result.messageId;
        result.cost = event.cost;
        break;
      case "error":
        throw event.error;
      default:
        break;
    }
  }
  return result;
}

/** Collect the frames of an SSE response body into `{event, data}` records. */
export function parseSse(body: string): Array<{ event?: string; data: string }> {
  const frames: Array<{ event?: string; data: string }> = [];
  for (const block of body.split(/\n\n/)) {
    if (block.trim() === "" || block.startsWith(":")) continue;
    let event: string | undefined;
    const dataLines: string[] = [];
    for (const line of block.split("\n")) {
      if (line.startsWith("event:")) event = line.slice(6).trim();
      else if (line.startsWith("data:")) dataLines.push(line.slice(5).replace(/^ /, ""));
    }
    if (dataLines.length === 0) continue;
    const frame: { event?: string; data: string } = { data: dataLines.join("\n") };
    if (event !== undefined) frame.event = event;
    frames.push(frame);
  }
  return frames;
}

/** Parse SSE frames whose payload is JSON. */
export function parseSseJson<T = unknown>(body: string): Array<{ event?: string; json: T }> {
  return parseSse(body)
    .filter((frame) => frame.data !== "[DONE]")
    .map((frame) => {
      const parsed = { json: JSON.parse(frame.data) as T } as { event?: string; json: T };
      if (frame.event !== undefined) parsed.event = frame.event;
      return parsed;
    });
}
