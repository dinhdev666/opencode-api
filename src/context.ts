/**
 * Shared application context passed to every route module.
 */
import type { Config } from "./config.js";
import type { Logger } from "./logger.js";
import type { Metrics } from "./metrics/registry.js";
import type { DrainController } from "./http/drain.js";
import type { UsageLedger } from "./usage/ledger.js";
import type { TurnRegistry } from "./upstream/turns.js";
import type { collectCompletion, runCompletion } from "./upstream/completion.js";
import type { OpencodeClient } from "./upstream/client.js";
import type { EventHub } from "./upstream/events.js";
import type { ModelRegistry } from "./upstream/models.js";
import type { UpstreamProcess } from "./upstream/process.js";
import type { SessionStore } from "./upstream/sessions.js";

/**
 * Completion entry points, exposed on the context so that tests can substitute a
 * scripted implementation without mocking ES modules.
 */
export interface CompletionRunner {
  run: typeof runCompletion;
  collect: typeof collectCompletion;
}

export interface AppContext {
  readonly config: Config;
  readonly log: Logger;
  readonly metrics: Metrics;
  readonly upstream: UpstreamProcess;
  readonly client: OpencodeClient;
  readonly events: EventHub;
  readonly models: ModelRegistry;
  readonly sessions: SessionStore;
  readonly drain: DrainController;
  readonly usage: UsageLedger;
  readonly turns: TurnRegistry;
  readonly completion: CompletionRunner;
}

/** Dependencies used by the completion orchestrator, derived from the context. */
export function completionDeps(ctx: AppContext) {
  return {
    client: ctx.client,
    events: ctx.events,
    models: ctx.models,
    sessions: ctx.sessions,
    config: ctx.config,
    log: ctx.log,
    metrics: ctx.metrics,
    usage: ctx.usage,
    turns: ctx.turns,
  };
}

/** Build the default completion runner wired to the upstream orchestrator. */
export async function defaultCompletionRunner(): Promise<CompletionRunner> {
  const { collectCompletion, runCompletion } = await import("./upstream/completion.js");
  return { run: runCompletion, collect: collectCompletion };
}
