/**
 * Lifecycle management for the OpenCode server this gateway talks to.
 *
 * Resolution order:
 *   1. an explicitly configured server (`OPENCODE_SERVER_URL`),
 *   2. a private `opencode serve` child process (default),
 *   3. a background OpenCode service discovered through `service.json`.
 */
import { type ChildProcessByStdio, spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import type { Readable } from "node:stream";
import type { Config } from "../config.js";
import { ApiError } from "../errors.js";
import type { Logger } from "../logger.js";
import type { Metrics } from "../metrics/registry.js";
import { findOpencodeBinary, isProcessAlive, readServiceDescriptor } from "./discovery.js";

/** The child process shape produced by spawning with `stdio: ["ignore","pipe","pipe"]`. */
export type SpawnedChild = ChildProcessByStdio<null, Readable, Readable>;

/** Starts the OpenCode server; injectable so tests can script the lifecycle. */
export type SpawnChildFn = (command: string, args: string[]) => SpawnedChild;

/** Test seams for `UpstreamProcess`. Production code leaves both unset. */
export interface UpstreamProcessOptions {
  spawn?: SpawnChildFn;
  findBinary?: (explicit?: string) => string | undefined;
  /**
   * Override background-service discovery. Tests use it to stay independent of
   * whatever `opencode serve` may be running on the machine.
   */
  discover?: () => Promise<UpstreamEndpoint | undefined>;
}

export type EndpointSource = "env" | "spawned" | "discovered";

/**
 * Message shapes that mean "this port is taken, try the next one".
 *
 * Deliberately narrow: `#spawn()` walks ten candidate ports, so a false positive
 * multiplies a slow failure by ten.
 */
const PORT_IN_USE = /EADDRINUSE|address already in use/i;

export interface UpstreamEndpoint {
  url: string;
  password?: string;
  source: EndpointSource;
  pid?: number;
  version?: string;
}

export interface UpstreamStatus {
  ready: boolean;
  source?: EndpointSource;
  url?: string;
  pid?: number;
  binary?: string;
  lastError?: string;
  lastStartedAt?: number;
  /** Last lines the child wrote to stderr, oldest first (bounded ring buffer). */
  stderrTail?: string[];
}

interface SpawnResult {
  endpoint: UpstreamEndpoint;
  child: SpawnedChild;
}

const LISTEN_PATTERN = /server listening on\s+(https?:\/\/\S+)/i;
const PASSWORD_PATTERN = /server password\s+(\S+)/i;
const VERSION_PATTERN = /opencode\s+v?(\d+\.\d+\.\d+\S*)/i;

/** How much of the child's output is retained for readiness diagnostics. */
const OUTPUT_TAIL_CHARS = 4_096;
/** How many recent stderr lines `status()` exposes. */
const STDERR_TAIL_LINES = 50;
/**
 * How much of an unterminated stderr line is retained.
 *
 * Only the completed lines are bounded by the ring buffer, so an unterminated
 * "line" (a child that writes binary garbage, or simply never emits a newline)
 * used to grow `#partial` without limit and made every later chunk cost
 * O(partial). An over-long line is diagnostic only, so only its tail is kept.
 */
const STDERR_PARTIAL_LIMIT_CHARS = 8_192;
/** First failure window; doubles per consecutive failure up to the cap. */
const START_BACKOFF_BASE_MS = 1_000;
const START_BACKOFF_MAX_MS = 30_000;

/**
 * Number of readiness scans performed, exposed for tests.
 *
 * After readiness is published the listener must not keep re-scanning the whole
 * output; the counter proves no scan happens after the spawn settled.
 */
export const readinessScans = {
  total: 0,
};

/**
 * Bounded tail of a child stream.
 *
 * The previous implementation kept every chunk in an array and re-joined it on
 * each arrival: unbounded memory plus quadratic CPU for the lifetime of the
 * gateway. Only the tail matters, both for the `server listening on` /
 * `server password` lines and for the readiness-error message.
 */
export class OutputTail {
  #text = "";

  constructor(private readonly limit: number) {}

  push(chunk: string): string {
    this.#text += chunk;
    if (this.#text.length > this.limit) this.#text = this.#text.slice(-this.limit);
    return this.#text;
  }

  get text(): string {
    return this.#text;
  }

  get length(): number {
    return this.#text.length;
  }
}

/**
 * Ring buffer of the child's most recent stderr lines.
 *
 * A readiness timeout or an exit right after spawn is the most common failure of
 * this module; the last lines explain why, and the log file is not reachable
 * from an operator without shell access.
 */
export class StderrTail {
  readonly #lines: string[] = [];
  readonly #limit: number;
  #partial = "";

  constructor(limit = STDERR_TAIL_LINES) {
    this.#limit = limit;
  }

  push(chunk: string): void {
    // Clamp before splitting so the buffer never grows past the cap, and each
    // splice below stays O(partial) instead of O(total bytes ever written).
    this.#partial = clampTail(this.#partial + chunk, STDERR_PARTIAL_LIMIT_CHARS);
    const parts = this.#partial.split("\n");
    this.#partial = parts.pop() ?? "";
    for (const part of parts) this.#append(part.replace(/\r$/, ""));
  }

  get lines(): string[] {
    return [...this.#lines];
  }

  get length(): number {
    return this.#lines.length;
  }

  clear(): void {
    this.#lines.length = 0;
    this.#partial = "";
  }

  #append(line: string): void {
    if (line.length === 0) return;
    this.#lines.push(line);
    if (this.#lines.length > this.#limit) this.#lines.shift();
  }
}

/** Keep at most the last `limit` characters, without copying a short string. */
function clampTail(value: string, limit: number): string {
  return value.length > limit ? value.slice(-limit) : value;
}

export class UpstreamProcess {
  /**
   * Instances that have spawned at least one child, and the single `process`
   * `exit` hook that kills their children.
   *
   * The registry exists so a process that builds many `UpstreamProcess`
   * instances (the test suite does) installs exactly one exit listener instead
   * of one per instance, which would trip Node's listener-leak warning.
   */
  static readonly #liveInstances = new Set<UpstreamProcess>();
  static #exitHookInstalled = false;

  readonly #config: Config;
  readonly #log: Logger;
  readonly #metrics: Metrics;
  readonly #spawnChild: SpawnChildFn;
  readonly #findBinary: (explicit?: string) => string | undefined;
  readonly #discoverService: () => Promise<UpstreamEndpoint | undefined>;

  #endpoint?: UpstreamEndpoint;
  #child?: SpawnedChild;
  #starting?: Promise<UpstreamEndpoint>;
  #stopping = false;
  /**
   * Set by `shutdown()` only. Unlike `#stopping` — which merely suppresses the
   * crash report for a process the gateway killed itself — this state is
   * permanent: once the process-exit path ran, no endpoint may be published and
   * no new `opencode serve` may be started.
   */
  #terminated = false;
  /**
   * Every child this instance ever spawned, including one that is still waiting
   * for readiness and therefore not yet tracked by `#child`. The process `exit`
   * hook and `shutdown()` iterate this set, so such a child cannot outlive the
   * gateway and keep the internal port.
   */
  readonly #liveChildren = new Set<SpawnedChild>();
  #lastError?: string;
  #lastStartedAt?: number;
  #binary?: string;
  /** Recent stderr of the currently supervised (or last spawned) server. */
  readonly #stderrTail = new StderrTail();
  /** Consecutive spawn failures; drives the backoff window. */
  #startFailures = 0;
  /** No spawn may be attempted before this instant after a failed start. */
  #startBackoffUntil = 0;
  /** Set by the first successful resolve; later spawns are "restart", not "initial". */
  #startedOnce = false;
  /** `stop()` was called, so the next successful spawn is a restart. */
  #stopped = false;
  /** A `markStale()`/`invalidate()` happened since the last resolve. */
  #stalePending = false;
  #invalidatedPending = false;

  constructor(
    config: Config,
    log: Logger,
    metrics: Metrics,
    options: UpstreamProcessOptions = {},
  ) {
    this.#config = config;
    this.#log = log;
    this.#metrics = metrics;
    this.#findBinary = options.findBinary ?? findOpencodeBinary;
    this.#spawnChild =
      options.spawn ??
      ((command, args) =>
        spawn(command, args, {
          cwd: config.workdir,
          env: {
            ...process.env,
            OPENCODE_DISABLE_AUTOUPDATE: "1",
            NO_COLOR: "1",
          },
          stdio: ["ignore", "pipe", "pipe"],
          windowsHide: true,
        }) as SpawnedChild);
    this.#binary = this.#findBinary(config.upstreamBin);
    this.#discoverService = options.discover ?? (() => this.#discover());
  }

  get binary(): string | undefined {
    return this.#binary;
  }

  status(): UpstreamStatus {
    return {
      ready: this.#endpoint !== undefined,
      source: this.#endpoint?.source,
      url: this.#endpoint?.url,
      pid: this.#endpoint?.pid,
      binary: this.#binary,
      lastError: this.#lastError,
      lastStartedAt: this.#lastStartedAt,
      stderrTail: this.#stderrTail.lines,
    };
  }

  /** Return a live endpoint, spawning or discovering one when necessary. */
  async resolve(): Promise<UpstreamEndpoint> {
    this.#assertNotTerminated();
    if (this.#endpoint && (this.#endpoint.source !== "spawned" || isProcessAlive(this.#endpoint.pid))) {
      return this.#endpoint;
    }
    if (this.#starting) return this.#starting;
    this.#starting = this.#resolveInternal().finally(() => {
      this.#starting = undefined;
    });
    return this.#starting;
  }

  /** Drop the cached endpoint so the next call re-resolves it. */
  async invalidate(reason: string): Promise<void> {
    this.#log.warn({ reason, url: this.#endpoint?.url }, "invalidating upstream endpoint");
    // Recorded only when an endpoint was actually published: the orchestrator
    // also invalidates a *session* (reason `stale-session`), which is not an
    // upstream restart and must not be counted as one.
    if (this.#endpoint) this.#invalidatedPending = true;
    this.#endpoint = undefined;
  }

  async stop(): Promise<void> {
    this.#stopping = true;
    this.#stopped = true;
    const child = this.#child;
    this.#child = undefined;
    this.#endpoint = undefined;
    if (!child || child.exitCode !== null) return;
    await new Promise<void>((resolve) => {
      const timer = setTimeout(() => {
        try {
          child.kill("SIGKILL");
        } catch {
          /* already gone */
        }
        resolve();
      }, 5_000);
      child.once("exit", () => {
        clearTimeout(timer);
        resolve();
      });
      try {
        child.kill("SIGTERM");
      } catch {
        clearTimeout(timer);
        resolve();
      }
    });
  }

  /**
   * Terminal counterpart of `stop()` for the process-exit path.
   *
   * `stop()` stays deliberately non-terminal: `POST /admin/upstream/restart`
   * (`src/routes/admin.ts`) and the retry paths call `stop()`/`invalidate()` and
   * then `resolve()` again to get a replacement server, which
   * `test/process.test.ts` pins. `shutdown()` marks the instance terminal first,
   * so a `resolve()` that raced the shutdown can no longer start a server, and
   * then terminates everything this instance spawned:
   *
   * * a start that is still waiting for readiness has not reached `#child` yet
   *   and is bounded only by `upstreamStartTimeoutMs` (30 s by default, longer
   *   than the 10 s drain), so its already-spawned children are killed now so
   *   the pending `resolve()` settles instead of outliving `process.exit(0)`;
   * * the adopted child is then stopped exactly as `stop()` does.
   *
   * After it returns no child of this instance is alive and `resolve()` rejects.
   */
  async shutdown(): Promise<void> {
    this.#terminated = true;
    this.#stopping = true;

    const starting = this.#starting;
    if (starting) {
      // `stop()` handles the adopted child gracefully; every other child this
      // instance has already spawned is killed here.
      this.#killLiveChildren(this.#child);
      await starting.catch(() => undefined);
    }

    await this.stop();
    // `stop()` only knows `#child`: nothing else this instance started may
    // survive a terminal shutdown, in-process or at `process.exit()`.
    this.#killLiveChildren();
  }

  /**
   * Take ownership of a freshly spawned server.
   *
   * Exactly one child is supervised at a time. If the previous child is still
   * alive when a replacement arrives (a restart after `markStale()`, or an admin
   * restart that already dropped the endpoint), it is killed first: otherwise
   * the gateway would lose the only handle to a process that keeps listening on
   * the internal port.
   */
  #adopt(child: SpawnedChild): void {
    const previous = this.#child;
    this.#child = child;
    if (!previous || previous === child || previous.exitCode !== null) return;
    this.#log.warn({ pid: previous.pid }, "terminating the previous OpenCode server before starting a new one");
    try {
      previous.kill("SIGKILL");
    } catch {
      /* already gone */
    }
  }

  async #resolveInternal(): Promise<UpstreamEndpoint> {
    this.#lastError = undefined;
    this.#assertNotTerminated();

    // After a failed start, refuse to spawn again inside the backoff window: a
    // crash-looping `opencode serve` would otherwise turn ordinary traffic into a
    // fork storm (one child, two `mkdirSync` calls and a log file handle per
    // request). `#starting` only dedupes attempts that overlap in time.
    const backoffLeft = this.#startBackoffUntil - Date.now();
    if (backoffLeft > 0) {
      throw ApiError.unavailable(
        `The OpenCode server failed to start ${this.#startFailures} time(s) in a row; ` +
          `retrying in ${backoffLeft} ms.`,
        { code: "upstream_unavailable" },
      );
    }

    if (this.#config.upstreamUrl) {
      const endpoint: UpstreamEndpoint = {
        url: this.#config.upstreamUrl.replace(/\/+$/, ""),
        password: this.#config.upstreamPassword,
        source: "env",
      };
      if (await this.#probe(endpoint)) {
        this.#assertNotTerminated();
        this.#endpoint = endpoint;
        return endpoint;
      }
      this.#lastError = `Configured OPENCODE_SERVER_URL is not reachable: ${endpoint.url}`;
      throw ApiError.unavailable(this.#lastError, { code: "upstream_unreachable" });
    }

    const failures: string[] = [];

    if (this.#config.upstreamAutostart) {
      try {
        const spawned = await this.#spawn();
        this.#endpoint = spawned.endpoint;
        this.#lastStartedAt = Date.now();
        this.#startFailures = 0;
        this.#startBackoffUntil = 0;
        const reason = this.#nextStartReason();
        this.#startedOnce = true;
        this.#metrics.upstreamRestarts.inc({ reason });
        this.#log.info(
          { url: spawned.endpoint.url, pid: spawned.endpoint.pid, binary: this.#binary, reason },
          "started private OpenCode server",
        );
        return spawned.endpoint;
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        failures.push(`spawn failed: ${message}`);
        this.#startFailures += 1;
        const delayMs = Math.min(2 ** this.#startFailures * START_BACKOFF_BASE_MS, START_BACKOFF_MAX_MS);
        this.#startBackoffUntil = Date.now() + delayMs;
        this.#log.warn(
          { err: message, failures: this.#startFailures, retryInMs: delayMs },
          "could not start private OpenCode server; trying discovery",
        );
      }
    }

    // A shutdown that arrived while the spawn was failing must not spend another
    // probe budget on discovery, and must not publish an endpoint afterwards.
    this.#assertNotTerminated();

    const discovered = await this.#discoverService();
    if (discovered) {
      this.#assertNotTerminated();
      this.#endpoint = discovered;
      // Discovery succeeded, so the failure chain is broken: a later resolve
      // after this endpoint dies must not be blocked by the spawn backoff.
      this.#startFailures = 0;
      this.#startBackoffUntil = 0;
      this.#log.info({ url: discovered.url, pid: discovered.pid }, "using discovered OpenCode service");
      return discovered;
    }
    failures.push("no running OpenCode background service was found");

    this.#lastError = failures.join("; ");
    throw ApiError.unavailable(
      `Unable to reach an OpenCode server. ${this.#lastError}. ` +
        "Install the OpenCode CLI, or set OPENCODE_SERVER_URL and OPENCODE_SERVER_PASSWORD.",
      { code: "upstream_unavailable" },
    );
  }

  async #discover(): Promise<UpstreamEndpoint | undefined> {
    const descriptor = readServiceDescriptor();
    if (!descriptor) return undefined;
    const endpoint: UpstreamEndpoint = {
      url: descriptor.url.replace(/\/+$/, ""),
      password: descriptor.password,
      source: "discovered",
      pid: descriptor.pid,
      version: descriptor.version,
    };
    if (!descriptor.pid || isProcessAlive(descriptor.pid)) {
      if (await this.#probe(endpoint)) return endpoint;
    }
    return undefined;
  }

  /** Check that an endpoint answers an authenticated request. */
  async #probe(endpoint: UpstreamEndpoint, timeoutMs = 5_000): Promise<boolean> {
    try {
      const response = await fetch(`${endpoint.url}/api/model`, {
        headers: authHeaders(endpoint.password),
        signal: AbortSignal.timeout(timeoutMs),
      });
      // 401 still proves something is listening, but with the wrong password.
      return response.ok || response.status === 400;
    } catch {
      return false;
    }
  }

  async #spawn(): Promise<SpawnResult> {
    // A previous `stop()` set this flag so the exit of the process it killed is
    // not reported as a crash. A fresh spawn starts a new supervision cycle.
    this.#stopping = false;
    this.#assertNotTerminated();
    if (!this.#binary) {
      this.#binary = this.#findBinary(this.#config.upstreamBin);
    }
    if (!this.#binary) {
      throw new Error(
        "OpenCode CLI executable not found. Set OPENCODE_BIN to the full path of the opencode binary.",
      );
    }
    // Installed before the first child exists, so a start that never reaches
    // readiness is still covered when the gateway dies without running its
    // shutdown handler.
    this.#installExitHook();

    const logDir = path.join(this.#config.dataDir, "logs");
    fs.mkdirSync(logDir, { recursive: true });
    fs.mkdirSync(this.#config.workdir, { recursive: true });

    const attempts = 10;
    let lastError = "unknown error";

    for (let attempt = 0; attempt < attempts; attempt += 1) {
      const port = this.#config.upstreamPort + attempt;
      try {
        const spawned = await this.#spawnOnPort(port, logDir);
        // A `shutdown()` that arrived while the server was starting must not
        // adopt it: the process-exit path has already cleared the handle it
        // would look at, so the child would outlive the gateway.
        if (this.#terminated) {
          try {
            spawned.child.kill("SIGKILL");
          } catch {
            /* already gone */
          }
          throw shuttingDownError();
        }
        // Track the child so `stop()` and shutdown can terminate it; without
        // this every restart would leak a server process and its port.
        this.#adopt(spawned.child);
        return spawned;
      } catch (error) {
        lastError = error instanceof Error ? error.message : String(error);
        // Only a port collision justifies the next candidate port. The check
        // used to include a bare `port`, which also matched "did not report
        // readiness" — a hung start was then retried ten times, spawning ten
        // servers over five minutes, instead of failing once.
        if (!PORT_IN_USE.test(lastError)) throw error;
      }
    }

    throw new Error(lastError);
  }

  async #spawnOnPort(port: number, logDir: string): Promise<SpawnResult> {
    const args = [
      "serve",
      "--hostname",
      this.#config.upstreamHost,
      "--port",
      String(port),
      ...this.#config.upstreamExtraArgs,
    ];

    this.#log.debug({ binary: this.#binary, args }, "spawning OpenCode server");

    // A new server's output must not be mixed with the previous one's.
    this.#stderrTail.clear();
    const child = this.#spawnChild(this.#binary as string, args);

    // Registered synchronously: from here on the child is a process that exists,
    // even though it will only become `#child` once it reports readiness.
    this.#liveChildren.add(child);
    child.once("exit", () => {
      this.#liveChildren.delete(child);
    });

    const logStream = fs.createWriteStream(path.join(logDir, `opencode-${port}.log`), { flags: "a" });

    return await new Promise<SpawnResult>((resolve, reject) => {
      let settled = false;
      const stdout = new OutputTail(OUTPUT_TAIL_CHARS);
      const stderr = new OutputTail(OUTPUT_TAIL_CHARS);

      const finish = (error?: Error, value?: SpawnResult): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (error) {
          try {
            child.kill("SIGKILL");
          } catch {
            /* ignore */
          }
          reject(error);
        } else if (value) {
          resolve(value);
        }
      };

      const timer = setTimeout(() => {
        finish(
          new Error(
            `OpenCode server did not report readiness within ${this.#config.upstreamStartTimeoutMs} ms. ` +
              `stderr: ${stderr.text.trim().slice(-500)}`,
          ),
        );
      }, this.#config.upstreamStartTimeoutMs);

      /** Scan the accumulated output for the readiness lines. */
      const inspect = (chunk: string, sink: OutputTail): void => {
        const combined = sink.push(chunk);
        readinessScans.total += 1;
        const listen = LISTEN_PATTERN.exec(combined);
        const password = PASSWORD_PATTERN.exec(combined);
        if (listen?.[1] && password?.[1]) {
          const version = VERSION_PATTERN.exec(combined)?.[1];
          finish(undefined, {
            endpoint: {
              url: listen[1].replace(/\/+$/, ""),
              password: password[1],
              source: "spawned",
              pid: child.pid,
              version,
            },
            child,
          });
        }
      };

      child.stdout.setEncoding("utf8");
      child.stderr.setEncoding("utf8");
      child.stdout.on("data", (chunk: string) => {
        logStream.write(chunk);
        if (!settled) inspect(chunk, stdout);
      });
      child.stderr.on("data", (chunk: string) => {
        logStream.write(chunk);
        // The stderr ring buffer is fed for the whole lifetime of the child, not
        // only while waiting for readiness: an operator needs the reason a
        // long-running server died, not just the reason a start failed.
        this.#stderrTail.push(chunk);
        if (!settled) inspect(chunk, stderr);
      });

      child.once("error", (error) => finish(error));
      child.once("exit", (code, signal) => {
        logStream.end();
        if (!settled) {
          finish(
            new Error(
              `OpenCode server exited before becoming ready (code=${code ?? "null"}, signal=${signal ?? "null"}). ` +
                `stderr: ${stderr.text.trim().slice(-500)}`,
            ),
          );
          return;
        }
        this.#onChildExit(child, code, signal);
      });
    });
  }

  /**
   * Best-effort synchronous kill so the private server does not outlive the
   * gateway when the process is terminated without running the shutdown handler
   * (for example SIGKILL, or a task-manager kill on Windows).
   *
   * Every child this instance spawned is iterated, not only the adopted
   * `#child`: a start that is still waiting for readiness has no handle there
   * yet, and killing it at exit time is the last chance to release its port.
   */
  #installExitHook(): void {
    UpstreamProcess.#liveInstances.add(this);
    if (UpstreamProcess.#exitHookInstalled) return;
    UpstreamProcess.#exitHookInstalled = true;
    process.once("exit", () => {
      for (const instance of UpstreamProcess.#liveInstances) instance.#killLiveChildren();
    });
  }

  /** SIGKILL every child this instance spawned that is still alive, except `skip`. */
  #killLiveChildren(skip?: SpawnedChild): void {
    for (const child of this.#liveChildren) {
      if (child === skip || child.exitCode !== null) continue;
      try {
        child.kill("SIGKILL");
      } catch {
        /* already gone */
      }
    }
  }

  /** Terminal-state guard: nothing may resolve or spawn after `shutdown()`. */
  #assertNotTerminated(): void {
    if (this.#terminated) throw shuttingDownError();
  }

  /**
   * React to the death of a supervised server.
   *
   * Only the child that is currently tracked may reset the gateway state: an old
   * child that was replaced and exits late must not clear the endpoint or the
   * handle of its successor.
   */
  #onChildExit(child: SpawnedChild, code: number | null, signal: NodeJS.Signals | null): void {
    if (this.#stopping) return;
    if (this.#child !== child) return;
    this.#log.error({ code, signal }, "OpenCode server process exited");
    this.#lastError = `OpenCode server exited (code=${code ?? "null"}, signal=${signal ?? "null"})`;
    this.#endpoint = undefined;
    this.#child = undefined;
  }

  /**
   * Mark the current endpoint dead, e.g. after a timeout, a network error or an
   * authentication failure.
   *
   * The endpoint is always dropped, including a spawned one: keeping it would
   * make every later request reuse a URL that just failed. A spawned server is
   * also killed here, so the next `resolve()` starts a replacement instead of
   * leaving a hung child listening on the internal port.
   */
  markStale(reason: string): void {
    const stale = this.#endpoint;
    this.#endpoint = undefined;
    this.#lastError = reason;
    if (stale) this.#stalePending = true;

    if (stale?.source !== "spawned") return;
    const child = this.#child;
    if (!child || child.exitCode !== null) return;

    // Clear the handle before killing: the exit of a server we no longer track
    // must not overwrite `lastError` (see `#onChildExit`).
    this.#child = undefined;
    this.#log.warn({ pid: child.pid, reason }, "terminating the stale OpenCode server");
    try {
      child.kill("SIGKILL");
    } catch {
      /* already gone */
    }
  }

  /**
   * Classify the next published server for `upstream_restarts_total{reason}`.
   *
   * The first start of the instance is `initial`; a server started after a
   * `stop()` is a `restart`; one started while an endpoint had been declared
   * stale (a timeout, a network error or a rejected credential) is `stale`; and
   * an explicit `invalidate()` is `invalidated`. Every value is consumed once, so
   * a failed resolve does not leak its reason onto the next one.
   */
  #nextStartReason(): "initial" | "stale" | "invalidated" | "restart" {
    if (this.#stopped) {
      this.#stopped = false;
      this.#stalePending = false;
      this.#invalidatedPending = false;
      return "restart";
    }
    if (this.#stalePending) {
      this.#stalePending = false;
      this.#invalidatedPending = false;
      return "stale";
    }
    if (this.#invalidatedPending) {
      this.#invalidatedPending = false;
      return "invalidated";
    }
    return this.#startedOnce ? "restart" : "initial";
  }
}

/** The error every entry point throws once `shutdown()` made the instance terminal. */
function shuttingDownError(): ApiError {
  return ApiError.unavailable("upstream is shutting down", { code: "upstream_unavailable" });
}

export function authHeaders(password: string | undefined): Record<string, string> {
  if (!password) return {};
  const token = Buffer.from(`opencode:${password}`, "utf8").toString("base64");
  return { authorization: `Basic ${token}` };
}