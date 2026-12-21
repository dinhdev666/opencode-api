#!/usr/bin/env node
/**
 * opencode-api entry point.
 *
 * Boots the gateway: configuration, logging, upstream supervision, Fastify.
 */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { config as loadDotenv } from "dotenv";
import { authRequired, DEFAULT_API_KEY, ensureDataDirs, loadConfig, shortCredentialWarnings } from "./config.js";
import { buildServer } from "./server.js";
import { createLogger } from "./logger.js";
import { createMetrics } from "./metrics/registry.js";
import type { AppContext } from "./context.js";
import { defaultCompletionRunner } from "./context.js";
import { DrainController } from "./http/drain.js";
import { shutdown as performShutdown } from "./http/shutdown.js";
import { setMediaLogger } from "./media/resolve.js";
import { OpencodeClient } from "./upstream/client.js";
import { EventHub } from "./upstream/events.js";
import { ModelRegistry } from "./upstream/models.js";
import { UpstreamProcess } from "./upstream/process.js";
import { SessionStore } from "./upstream/sessions.js";
import { TurnRegistry } from "./upstream/turns.js";
import { UsageLedger } from "./usage/ledger.js";
import { SERVICE_NAME, VERSION } from "./version.js";
import {
  defaultApiKeyNote,
  defaultKeyExposureWarning,
  metricsPublicWarning,
  privateMediaUrlWarning,
  trustProxyWarning,
} from "./startup.js";

/** Directory holding this file: `<root>/dist` when built, `<root>/src` under tsx. */
const moduleDir = path.dirname(fileURLToPath(import.meta.url));
/** Project root, so `.env` is found regardless of the current working directory. */
const projectRoot = path.resolve(moduleDir, "..");

/**
 * Load `.env` from the project root first, then from the working directory.
 * `dotenv` never overrides variables that are already set, so real environment
 * variables always win.
 */
const envFiles = [...new Set([path.join(projectRoot, ".env"), path.join(process.cwd(), ".env")])];
const loadedEnvFiles = envFiles.filter((file) => fs.existsSync(file));
for (const file of loadedEnvFiles) {
  loadDotenv({ path: file, quiet: true });
}

async function main(): Promise<void> {
  const config = loadConfig();
  ensureDataDirs(config);

  const log = createLogger(config);
  // Media failures report a fixed message class to the caller; the transport
  // detail (errno, URL, status) is logged through this hook instead.
  setMediaLogger(log);

  // The quickstart that keeps the published default key on a reachable bind is
  // reported, never refused: a container started with no environment must come up
  // and serve, and the operator owns the decision. Logged at `error` so it stands
  // out in production logs, and written to stderr so it is visible on a terminal
  // and in a container's crash-free startup output.
  const defaultKeyExposure = defaultKeyExposureWarning({
    ...config,
    adminApiKeys: config.adminApiKeys,
    ...(config.metricsToken === undefined ? {} : { metricsToken: config.metricsToken }),
  });
  if (defaultKeyExposure !== undefined) {
    // The published key can be exposed through any of the three credential tiers
    // `defaultKeyExposureWarning()` inspects, and this branch runs for all of
    // them. The structured field used to hard-code `usingDefaultApiKey: true`,
    // which is wrong on the admin-key and metrics-token tiers (there
    // `config.usingDefaultApiKey` is false), so alerting on it was wrong in both
    // directions. Log the real flag and the tier that actually accepts the key,
    // in the same precedence order the warning uses.
    const exposedTier = config.usingDefaultApiKey
      ? "OPENCODE_API_KEYS"
      : config.adminApiKeys.includes(DEFAULT_API_KEY)
        ? "OPENCODE_ADMIN_API_KEYS"
        : "OPENCODE_METRICS_TOKEN";
    log.error(
      { host: config.host, usingDefaultApiKey: config.usingDefaultApiKey, exposedTier },
      "the published default API key is accepted on a network-reachable host",
    );
    process.stderr.write(`\n${defaultKeyExposure}\n\n`);
  } else if (config.usingDefaultApiKey) {
    // Readable on the terminal as well as in the structured log: a published
    // default key means anyone who can reach the port can use the gateway.
    log.warn({ usingDefaultApiKey: true }, "using the built-in default API key");
    process.stderr.write(`\n${defaultApiKeyNote(projectRoot)}\n\n`);
  }

  for (const warning of shortCredentialWarnings(config)) {
    // Tier and length only: the credential value never reaches the log.
    log.warn(
      { tier: warning.tier, length: warning.length },
      `a configured ${warning.tier} credential is shorter than 16 characters; use a longer random secret`,
    );
  }

  const privateMediaWarning = privateMediaUrlWarning(config);
  if (privateMediaWarning !== undefined) {
    // Security-relevant misconfiguration: logged at `error` so it stands out in
    // production logs as well as on the terminal. Startup is not refused: the
    // documented Docker flow binds HOST=0.0.0.0 deliberately.
    log.error({ host: config.host, allowPrivateMediaUrls: true }, "remote media may target private addresses");
    process.stderr.write(`\n${privateMediaWarning}\n\n`);
  }

  const metricsWarning = metricsPublicWarning(config);
  if (metricsWarning !== undefined) {
    // Same class as the note above: an operator choice with a security
    // consequence, reported loudly and never fatal.
    log.error({ host: config.host, metricsPublic: true }, "the metrics endpoint is anonymous on a reachable host");
    process.stderr.write(`\n${metricsWarning}\n\n`);
  }

  const proxyWarning = trustProxyWarning(config);
  if (proxyWarning !== undefined) {
    // A hop count or `true` lets a direct caller choose `request.ip`, which the
    // credential-less rate-limit buckets are keyed on. Non-fatal: behind a proxy
    // that overwrites `x-forwarded-for` the setting can still be right.
    log.error({ host: config.host, trustProxy: config.trustProxy }, "trusted proxy headers are caller-controlled");
    process.stderr.write(`\n${proxyWarning}\n\n`);
  }

  const metrics = createMetrics({ enabled: config.metricsEnabled });
  const upstream = new UpstreamProcess(config, log, metrics);
  const client = new OpencodeClient(upstream, config, log, metrics);
  const events = new EventHub(upstream, config, log, metrics);
  const models = new ModelRegistry(client, config, log);
  const sessions = new SessionStore(config, log, metrics);
  const drain = new DrainController();
  const usage = new UsageLedger({ persistPath: config.usageLedgerPath });
  const turns = new TurnRegistry();
  sessions.onEvict((sessionId) => {
    void client.deleteSession(sessionId).catch(() => {
      /* best effort: the session may already be gone */
    });
  });
  sessions.startSweeper();

  const ctx: AppContext = {
    config,
    log,
    metrics,
    upstream,
    client,
    events,
    models,
    sessions,
    drain,
    usage,
    turns,
    completion: await defaultCompletionRunner(),
  };
  const app = await buildServer(ctx);

  let shuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (shuttingDown) {
      // A repeat signal is the operator (or the supervisor) asking to stop now.
      // Returning silently left a hung stop hook with no way out: the drain is
      // bounded, but a hook that never settles is not.
      log.warn({ signal }, "second shutdown signal received; exiting now");
      process.exit(1);
    }
    shuttingDown = true;
    log.info({ signal }, "received shutdown signal");
    await performShutdown(ctx, app, config.drainMs);
    process.exit(0);
  };

  /**
   * Signals handled on every path, registered *before* the upstream warm-up.
   *
   * The warm-up below spawns the child before `app.listen` runs, so a signal
   * received during a slow cold start used to terminate the process with the
   * child alive (and nothing ever reclaims the internal port). SIGHUP is
   * included for the same reason. `performShutdown()` wraps every hook in its own
   * try/catch and its drain tolerates an app that never listened.
   */
  for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) {
    process.on(signal, () => {
      // A failed shutdown has already closed the HTTP server and set
      // `shuttingDown`, so any later signal is ignored: without an exit code the
      // supervisor sees a process that is half-alive. Log it and leave with a
      // failure code instead.
      void shutdown(signal).catch((error: unknown) => {
        log.error(
          { err: error instanceof Error ? error.message : String(error), signal },
          "shutdown failed; exiting",
        );
        process.exit(1);
      });
    });
  }

  process.on("unhandledRejection", (reason) => {
    log.error({ err: reason instanceof Error ? reason.message : String(reason) }, "unhandled promise rejection");
  });
  process.on("uncaughtException", (error) => {
    // Keep the log line, then leave: a process in an unknown state must not keep
    // accepting requests.
    log.error({ err: error.message, stack: error.stack }, "uncaught exception");
    process.exit(1);
  });

  // Warm the upstream connection and model catalog without blocking startup.
  // Runs after the signal handlers so a signal during a slow cold start stops
  // the child it spawns instead of orphaning it.
  void (async () => {
    try {
      events.start();
      const catalog = await models.catalog();
      log.info(
        { models: catalog.models.length, agents: catalog.agents.map((agent) => agent.id) },
        "OpenCode upstream ready",
      );
    } catch (error) {
      log.warn(
        { err: error instanceof Error ? error.message : String(error) },
        "OpenCode upstream is not available yet; the gateway will retry on demand",
      );
    }
  })();

  await app.listen({ host: config.host, port: config.port });
  log.info(
    {
      service: SERVICE_NAME,
      version: VERSION,
      url: `http://${config.host}:${config.port}`,
      workdir: config.workdir,
      agent: config.agent,
      authRequired: authRequired(config) && config.apiKeys.length > 0,
    },
    "opencode-api listening",
  );
}

main().catch((error: unknown) => {
  // The logger may not exist yet; write to stderr directly.
  process.stderr.write(`opencode-api failed to start: ${error instanceof Error ? error.stack ?? error.message : String(error)}\n`);
  process.exit(1);
});
