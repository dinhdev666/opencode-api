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

/**
 * Outcome of the readiness probe.
 *
 * `"unauthorized"` and `"absent"` used to be collapsed into a boolean, which
 * reported a wrong `OPENCODE_SERVER_PASSWORD` (HTTP 401) as "not reachable" and
 * hid the real cause behind a generic message. A 400 still counts as reachable:
 * an OpenCode build may answer that to an unauthenticated probe.
 */
export type ProbeResult = "ok" | "unauthorized" | "absent";

/** Probes one endpoint; injectable so tests do not need a listening server. */
export type ProbeFn = (endpoint: UpstreamEndpoint, timeoutMs?: number) => Promise<ProbeResult>;

/** Test seams for `UpstreamProcess`. Production code leaves all of them unset. */
export interface UpstreamProcessOptions {
  spawn?: SpawnChildFn;
  findBinary?: (explicit?: string) => string | undefined;
  /**
   * Override background-service discovery. Tests use it to stay independent of
   * whatever `opencode serve` may be running on the machine.
   */
  discover?: () => Promise<UpstreamEndpoint | undefined>;
  /**
   * Override the readiness probe. Tests use it to script `ok` / `unauthorized` /
   * `absent` without standing up an HTTP listener; the default implementation
   * performs a real `GET /api/model` with its own 5 s bound.
   */
  probe?: ProbeFn;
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
  /**
   * Monotonic publication id.
   *
   * A request captures the generation of the endpoint it used, so a late
   * failure can be ignored once a replacement has been published. Optional so
   * scripted endpoints in tests keep working; an absent id means "unscoped".
   */
  generation?: number;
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
 * Longest unterminated child output line held before the log file drops the
 * rest of that line. Complete lines are redacted as a unit so a marker or its
 * value split across pipe chunks is always seen together.
 */
const MAX_LOG_PARTIAL_LINE_CHARS = 256 * 1024;
/** Most log bytes queued while a rotated stream is still closing. */
const MAX_PENDING_LOG_BYTES = 1024 * 1024;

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
    const pending = this.#partial + chunk;
    // Only the newest lines matter (the ring keeps `#limit`), so walk back from
    // the end and split just that suffix: clamping the whole chunk to 8 KiB
    // before splitting used to discard every complete line a burst carried, so
    // `/admin/status` showed a truncated blob instead of the last 50 lines.
    const lastTerminator = pending.lastIndexOf("\n");
    if (lastTerminator === -1) {
      // No complete line in this chunk: everything is still the partial tail.
      this.#partial = clampTail(pending, STDERR_PARTIAL_LIMIT_CHARS);
      return;
    }

    // Whatever follows the final terminator has no newline yet: the partial tail.
    this.#partial = clampTail(pending.slice(lastTerminator + 1), STDERR_PARTIAL_LIMIT_CHARS);

    // `found` is newest-first; the ring is a ring, but `lines` is documented and
    // tested in chronological order. Only non-empty lines count against the
    // budget: `#append` drops empty segments, so counting them let a burst of
    // blank lines consume the whole walk and lose a real line that was complete
    // in the same chunk.
    const found: string[] = [];
    let terminator = lastTerminator;
    while (found.length < this.#limit) {
      // `lastIndexOf` clamps a negative index to 0, so a leading newline would
      // otherwise report the same position forever.
      const previous = terminator <= 0 ? -1 : pending.lastIndexOf("\n", terminator - 1);
      const line = pending.slice(previous + 1, terminator).replace(/\r$/, "");
      if (line.length > 0) found.push(clampTail(line, STDERR_PARTIAL_LIMIT_CHARS));
      if (previous === -1) break;
      terminator = previous;
    }
    for (let index = found.length - 1; index >= 0; index -= 1) {
      const line = found[index];
      if (line !== undefined) this.#append(line);
    }
  }

  get lines(): string[] {
    return [...this.#lines];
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

/**
 * Mask the upstream server credential inside free-form child output.
 *
 * The spawned server prints `server password <random>` on its own stdout (that
 * line is how the gateway learns the credential), so a verbatim copy of the
 * child stream writes the password to `<dataDir>/logs/opencode-<port>.log` and
 * `GET /admin/status` would echo it back to any authenticated caller. The same
 * masking is applied to the stderr excerpts embedded in spawn error messages.
 *
 * Deliberately narrow: only the value that follows the `server password` marker
 * and a Basic credential are replaced, so ordinary diagnostics survive verbatim.
 */
export function redactUpstreamSecret(text: string): string {
  return text
    .replace(/(server password\s+)\S+/gi, "$1[redacted]")
    .replace(/(authorization:\s*Basic\s+)[A-Za-z0-9+/=]+/gi, "$1[redacted]");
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

  /**
   * Number of instances the process-exit hook still holds, exposed for tests.
   *
   * An instance is dropped once it has no live child and no start in flight, so a
   * host that builds and disposes gateways with the deliberately non-terminal
   * `stop()` does not retain each one (config, logger, metrics, stderr tail) for
   * the lifetime of the process. It is installed again on the next spawn.
   */
  static get liveInstanceCount(): number {
    return UpstreamProcess.#liveInstances.size;
  }

  readonly #config: Config;
  readonly #log: Logger;
  readonly #metrics: Metrics;
  readonly #spawnChild: SpawnChildFn;
  readonly #findBinary: (explicit?: string) => string | undefined;
  readonly #discoverService: () => Promise<UpstreamEndpoint | undefined>;
  readonly #probeEndpoint: ProbeFn;

  #endpoint?: UpstreamEndpoint;
  #child?: SpawnedChild;
  #starting?: Promise<UpstreamEndpoint>;
  #stopping = false;
  /**
   * Monotonic stop counter.
   *
   * `#stopping` is reset by every `#spawn()`, so it cannot answer "was a stop
   * requested after this resolve began?". A resolve captures the value on entry
   * and refuses to publish an endpoint once it changed, which is what keeps a
   * racing start from resurrecting an endpoint after `stop()`.
   */
  #stopGeneration = 0;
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
  /** Set by `reprobe()`: the endpoint was dropped but the child may still be
   * sound, so `#resolveInternal()` must re-verify the remembered endpoint before
   * spawning a replacement.
   */
  #reprobe = false;
  /** Last published endpoint for any source, used by the `reprobe()` re-verification. */
  #remembered?: UpstreamEndpoint;
  /** Monotonic counter behind `UpstreamEndpoint.generation`. */
  #endpointGeneration = 0;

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
    this.#probeEndpoint = options.probe ?? ((endpoint, timeoutMs) => this.#probe(endpoint, timeoutMs));
  }

  get binary(): string | undefined {
    return this.#binary;
  }

  status(): UpstreamStatus {
    const url = displayUpstreamUrl(this.#endpoint?.url);
    return {
      ready: this.#endpoint !== undefined,
      source: this.#endpoint?.source,
      ...(url === undefined ? {} : { url }),
      pid: this.#endpoint?.pid,
      binary: this.#binary,
      lastError: this.#lastError,
      lastStartedAt: this.#lastStartedAt,
      // Redacted on read as the authoritative boundary: a marker split across two
      // chunks is only caught here, never at push time.
      stderrTail: this.#stderrTail.lines.map(redactUpstreamSecret),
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
      // A failed spawn emits `error` and no `exit`, and its handler runs while
      // this promise is still in flight, so that release attempt is refused.
      // Re-checking here is what drops a dead instance from the process-exit
      // registry instead of retaining its config, logger and tail forever.
      this.#releaseExitHookIfIdle();
    });
    return this.#starting;
  }

  /** Drop the cached endpoint so the next call re-resolves it. */
  async invalidate(reason: string): Promise<void> {
    this.#log.warn({ reason, url: displayUpstreamUrl(this.#endpoint?.url) }, "invalidating upstream endpoint");
    // Recorded only when an endpoint was actually published: the orchestrator
    // also invalidates a *session* (reason `stale-session`), which is not an
    // upstream restart and must not be counted as one.
    if (this.#endpoint) this.#invalidatedPending = true;
    this.#endpoint = undefined;
    this.#forgetRemembered();
  }

  async stop(): Promise<void> {
    this.#stopGeneration += 1;
    this.#stopping = true;
    this.#stopped = true;
    // A deliberate stop is not a start failure. The accumulated bookkeeping
    // would otherwise make the caller's own next `resolve()` (the admin
    // restart path does exactly `stop()` then `resolve()`) fail with
    // `retrying in N ms` for up to 30 s, although a configured or discovered
    // server may be reachable. Cleared before the in-flight start is awaited:
    // a start that this stop interrupts still counts as its own failure.
    this.#startFailures = 0;
    this.#startBackoffUntil = 0;
    // A `reprobe()` request is about the endpoint that is being dropped here.
    this.#reprobe = false;
    const child = this.#child;
    this.#child = undefined;
    this.#endpoint = undefined;
    this.#forgetRemembered();

    // A start that is still inside its readiness window lives in `#liveChildren`
    // only, so `#child` alone is not enough: without this, a stop() during a cold
    // start was a no-op whose child was later adopted as the "replacement".
    this.#killLiveChildren(child);
    const starting = this.#starting;

    if (!child || child.exitCode !== null) {
      await starting?.catch(() => undefined);
      return;
    }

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
    // Callers observe a settled state: no start is left racing the stop.
    await starting?.catch(() => undefined);
  }

  /**
   * Drop the cached endpoint without touching the child.
   *
   * Used when a request timed out: a busy but alive server must not be killed
   * under every in-flight turn, which is what `markStale()` does. The next
   * `resolve()` re-verifies the remembered child endpoint first (with `#probe`'s
   * own 5 s bound) and only spawns a replacement when it no longer answers.
   */
  reprobe(reason: string, generation?: number): void {
    if (generation !== undefined && this.#endpoint?.generation !== generation) {
      this.#log.debug(
        { reason, generation, current: this.#endpoint?.generation },
        "ignoring a re-probe request from a replaced endpoint",
      );
      return;
    }
    this.#lastError = reason;
    // Only an actually published endpoint is worth re-verifying. The flag is only
    // ever raised here, never lowered: a second timeout that arrives before the
    // next `resolve()` must not cancel the first one's re-verification, or the
    // spawn path would SIGKILL the child the first timeout deliberately spared.
    if (this.#endpoint !== undefined) this.#reprobe = true;
    this.#endpoint = undefined;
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
    this.#reprobe = false;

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
    // Terminal means terminal: the instance has nothing left to terminate, so
    // the process-exit registry must not retain it (with its config and logger)
    // for the lifetime of the process.
    UpstreamProcess.#liveInstances.delete(this);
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

  /**
   * Record a failed endpoint attempt and arm the bounded start backoff.
   *
   * Shared by the spawn path and the configured-`OPENCODE_SERVER_URL` probe so a
   * dead endpoint fails fast instead of being re-probed on every request.
   */
  #armStartBackoff(): number {
    this.#startFailures += 1;
    const delayMs = Math.min(2 ** this.#startFailures * START_BACKOFF_BASE_MS, START_BACKOFF_MAX_MS);
    this.#startBackoffUntil = Date.now() + delayMs;
    return delayMs;
  }

  async #resolveInternal(): Promise<UpstreamEndpoint> {
    this.#lastError = undefined;
    this.#assertNotTerminated();
    // A stop that arrives while this resolve is in flight must win: publishing an
    // endpoint afterwards made `status().ready` true after an operator stop and
    // let `POST /admin/upstream/restart` return the server it had just stopped.
    const stopGeneration = this.#stopGeneration;
    const assertNotStopped = (): void => {
      this.#assertNotTerminated();
      if (stopGeneration !== this.#stopGeneration) {
        throw ApiError.unavailable("The upstream was stopped while it was starting.", {
          code: "upstream_unavailable",
        });
      }
    };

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
      const probe = await this.#probeEndpoint(endpoint);
      if (probe === "ok") {
        assertNotStopped();
        const published = this.#publish(endpoint);
        // The configured endpoint answers: the failure chain is broken.
        this.#startFailures = 0;
        this.#startBackoffUntil = 0;
        return published;
      }
      if (probe === "unauthorized") {
        this.#lastError = unauthorizedMessage(endpoint.url);
        this.#armStartBackoff();
        throw ApiError.unavailable(this.#lastError, { code: "upstream_unauthorized" });
      }
      const displayUrl = displayUpstreamUrl(endpoint.url) as string;
      this.#lastError = `Configured OPENCODE_SERVER_URL is not reachable: ${displayUrl}`;
      // A dead configured upstream used to pay a fresh probe on every request
      // (and every hub reconnect). The same bounded window as the spawn path
      // makes the next attempt fail fast instead.
      const retryInMs = this.#armStartBackoff();
      this.#log.warn({ url: displayUrl, retryInMs }, "configured OpenCode server is not reachable; backing off");
      throw ApiError.unavailable(this.#lastError, { code: "upstream_unreachable" });
    }

    const failures: string[] = [];

    // A timed-out request marked the endpoint for re-verification, not for
    // replacement: probe the server the live child already published before
    // walking the spawn path, so one slow `/api/model` does not kill the server
    // under every in-flight turn.
    const remembered = this.#rememberedEndpoint();
    if (this.#reprobe && remembered) {
      this.#reprobe = false;
      const probe = await this.#probeEndpoint(remembered);
      assertNotStopped();
      if (probe === "ok") {
        const published = this.#publish(remembered);
        this.#log.info(
          { url: displayUpstreamUrl(remembered.url) },
          "re-verified the OpenCode server after a timed-out request",
        );
        return published;
      }
      // Re-verification failed, or proved an authentication problem: neither
      // keeps a child that cannot serve requests.
      this.#lastError =
        probe === "unauthorized"
          ? unauthorizedMessage(remembered.url)
          : `Re-probe failed for ${displayUpstreamUrl(remembered.url)}`;
      // The replacement this branch is about to spawn exists because a request
      // timed out (the only caller of `reprobe()`) and the re-verification then
      // failed — the documented `stale` class. Without the flag `#nextStartReason()`
      // counted it as `restart`, making a timeout-driven replacement
      // indistinguishable from an operator restart on `/admin/upstream/restart`.
      this.#stalePending = true;
      const child = this.#child;
      this.#child = undefined;
      this.#forgetRemembered();
      if (child && child.exitCode === null) {
        this.#log.warn({ pid: child.pid }, "terminating the OpenCode server that failed its re-probe");
        try {
          child.kill("SIGKILL");
        } catch {
          /* already gone */
        }
      }
    }

    if (this.#config.upstreamAutostart) {
      assertNotStopped();
      let spawned: SpawnResult | undefined;
      try {
        spawned = await this.#spawn();
        assertNotStopped();
        const published = this.#publish(spawned.endpoint);
        this.#reprobe = false;
        this.#lastStartedAt = Date.now();
        this.#startFailures = 0;
        this.#startBackoffUntil = 0;
        const reason = this.#nextStartReason();
        this.#startedOnce = true;
        this.#metrics.upstreamRestarts.inc({ reason });
        this.#log.info(
          { url: displayUpstreamUrl(spawned.endpoint.url), pid: spawned.endpoint.pid, binary: this.#binary, reason },
          "started private OpenCode server",
        );
        return published;
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        if (spawned !== undefined) {
          // `#spawn()` succeeded and only the `assertNotStopped()` after it threw:
          // a `stop()` that swept `#liveChildren` *before* this child was adopted
          // has already run, so nothing else will ever kill it. Without this the
          // server kept listening on its internal port for the life of the
          // process, and the caller was told "spawn failed" for a stop.
          this.#log.debug(
            { pid: spawned.endpoint.pid },
            "discarding the child of a start that lost the race with stop()",
          );
          try {
            spawned.child.kill("SIGKILL");
          } catch {
            /* already gone */
          }
          this.#releaseExitHookIfIdle();
          throw error;
        }
        failures.push(`spawn failed: ${message}`);
        const delayMs = this.#armStartBackoff();
        this.#log.warn(
          { err: message, failures: this.#startFailures, retryInMs: delayMs },
          "could not start private OpenCode server; trying discovery",
        );
      }
    }

    // A shutdown or stop that arrived while the spawn was failing must not spend
    // another probe budget on discovery, and must not publish an endpoint
    // afterwards.
    assertNotStopped();

    // Discovery carries the same backoff contract as the two paths above: without
    // arming it here a rejecting `discover` left `#startFailures` untouched, so
    // `resolve()` cleared `#starting` and the *next* request re-ran the whole
    // resolve — spawn attempt plus the endpoint probe — on every call.
    let discovered: UpstreamEndpoint | undefined;
    try {
      discovered = await this.#discoverService();
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      failures.push(`service discovery failed: ${message}`);
      const delayMs = this.#armStartBackoff();
      this.#log.warn(
        { err: message, failures: this.#startFailures, retryInMs: delayMs },
        "OpenCode service discovery failed",
      );
    }

    if (discovered) {
      assertNotStopped();
      const published = this.#publish(discovered);
      this.#reprobe = false;
      // Discovery succeeded, so the failure chain is broken: a later resolve
      // after this endpoint dies must not be blocked by the spawn backoff.
      this.#startFailures = 0;
      this.#startBackoffUntil = 0;
      this.#log.info({ url: displayUpstreamUrl(discovered.url), pid: discovered.pid }, "using discovered OpenCode service");
      return published;
    }
    failures.push("no running OpenCode background service was found");

    this.#lastError = failures.join("; ");
    throw ApiError.unavailable(
      `Unable to reach an OpenCode server. ${this.#lastError}. ` +
        "Install the OpenCode CLI, or set OPENCODE_SERVER_URL and OPENCODE_SERVER_PASSWORD.",
      { code: "upstream_unavailable" },
    );
  }

  /**
   * The endpoint the live child last published, or `undefined` when there is no
   * child to re-verify. Used by the `reprobe()` path after the cached endpoint
   * was dropped.
   */
  #rememberedEndpoint(): UpstreamEndpoint | undefined {
    const remembered = this.#remembered;
    if (remembered === undefined) return undefined;
    if (remembered.source !== "spawned") return remembered;
    const child = this.#child;
    if (!child || child.exitCode !== null) return undefined;
    return remembered;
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
      if ((await this.#probeEndpoint(endpoint)) === "ok") return endpoint;
    }
    return undefined;
  }

  /** Forget the last published endpoint, e.g. after a stop or a stale kill. */
  #forgetRemembered(): void {
    this.#remembered = undefined;
  }

  /**
   * Publish an endpoint under a fresh generation and remember it for `reprobe()`.
   *
   * Every source — configured, spawned and discovered — is remembered, so a
   * timeout on a discovered background service re-verifies that service instead
   * of falling through to a duplicate spawn or a second discovery.
   */
  #publish(endpoint: UpstreamEndpoint): UpstreamEndpoint {
    this.#endpointGeneration += 1;
    const published: UpstreamEndpoint = { ...endpoint, generation: this.#endpointGeneration };
    this.#endpoint = published;
    this.#remembered = { ...published };
    return published;
  }

  /** Check that an endpoint answers an authenticated request. */
  async #probe(endpoint: UpstreamEndpoint, timeoutMs = 5_000): Promise<ProbeResult> {
    try {
      const response = await fetch(`${endpoint.url}/api/model`, {
        headers: authHeaders(endpoint.password),
        signal: AbortSignal.timeout(timeoutMs),
      });
      // The body is never read, so it must be cancelled on every path: undici
      // keeps the socket until the body is consumed, and every `reprobe()` of a
      // failing endpoint used to leak one unread body and descriptor.
      await response.body?.cancel().catch(() => undefined);
      if (response.ok) return "ok";
      // OpenCode 2.x answers 400 to an unauthenticated probe, so 400 has always
      // counted as "something is listening" and must keep doing so. 401/403 mean
      // the gateway presented the wrong or no `OPENCODE_SERVER_PASSWORD`.
      if (response.status === 400) return "ok";
      if (response.status === 401 || response.status === 403) return "unauthorized";
      return "absent";
    } catch {
      return "absent";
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

    // Never let a broken log destination escalate: an unhandled `'error'` event
    // from `createWriteStream` throws inside the event loop, reaches the
    // `uncaughtException` handler and kills every in-flight turn. The stream opens
    // asynchronously, so EACCES/EPERM/ENOSPC or a path that is a directory arrives
    // here after the spawn already returned. One warning, then the stream is
    // destroyed and later writes are skipped; `#stderrTail` keeps feeding so
    // diagnostics survive a broken log file.
    let logActive = true;
    const logPath = path.join(logDir, `opencode-${port}.log`);
    let logStream: fs.WriteStream | undefined;
    /** Bytes already in the current file; reset by every rotation. */
    let logBytes = 0;
    /** A rotation is waiting for the previous stream to close. */
    let rotating = false;
    /** The child exited while a rotation was in flight: close the replacement too. */
    let closeLogRequested = false;
    /** Payloads produced while the previous stream is closing. */
    const rotationQueue: string[] = [];
    let rotationQueueBytes = 0;
    /** The stream that asked for backpressure, if any. */
    let pausedByLog: fs.WriteStream | undefined;

    const resumeBackpressure = (stream?: fs.WriteStream): void => {
      if (pausedByLog === undefined) return;
      if (stream !== undefined && pausedByLog !== stream) return;
      pausedByLog = undefined;
      child.stdout.resume();
      child.stderr.resume();
    };

    /**
     * Open the child's log file, keeping the last write failure sticky.
     *
     * The stream opens asynchronously and is replaced on rotation, so the
     * `'error'` handler is installed per stream.
     */
    const openLogStream = (flags: "a" | "w"): fs.WriteStream => {
      const stream = fs.createWriteStream(logPath, { flags });
      stream.on("error", (error: Error) => {
        if (!logActive) return;
        logActive = false;
        this.#log.warn({ err: error.message, port }, "could not write the OpenCode server log file");
        resumeBackpressure(stream);
        rotationQueue.length = 0;
        rotationQueueBytes = 0;
        stream.destroy();
      });
      return stream;
    };
    // A path that is already a directory can never become the log file, but
    // `createWriteStream` treats it as an ordinary open and only surfaces EISDIR
    // on the first write — which may never come, because a quiet child produces
    // no output to write, and on Windows the error is delivered late enough to
    // race a test that waits for the warning. Probing the destination once makes
    // the failure immediate and platform-independent, and no stream is opened
    // against a path that cannot work.
    if (logActive && fs.existsSync(logPath) && fs.statSync(logPath).isDirectory()) {
      logActive = false;
      this.#log.warn({ port, path: logPath }, "could not write the OpenCode server log file");
    }
    logStream = logActive ? openLogStream("a") : undefined;
    // Seeded from the file that survived an earlier gateway run, so the cap
    // bounds the file itself rather than "what this process appended": the port
    // names are reused, and without the seed every restart could add another cap
    // worth of output to a file that is already full.
    try {
      logBytes = fs.statSync(logPath).size;
    } catch {
      /* the file does not exist yet */
    }

    /**
     * Append one payload and apply backpressure to the child when the stream
     * buffers.
     *
     * `write()` returning false is the only signal a slow disk gives. Ignoring it
     * let a chatty long-lived server grow the in-process buffer without bound
     * even though the file itself is capped.
     */
    const appendLogPayload = (payload: string): void => {
      const stream = logStream;
      if (!logActive || stream === undefined || stream.destroyed) return;
      const wrote = stream.write(payload);
      logBytes += Buffer.byteLength(payload);
      if (!wrote && pausedByLog === undefined) {
        pausedByLog = stream;
        child.stdout.pause();
        child.stderr.pause();
        stream.once("drain", () => resumeBackpressure(stream));
      }
    };

    /** Close the active log stream, deferring until an in-flight rotation ends. */
    const endLog = (): void => {
      if (rotating) {
        closeLogRequested = true;
        return;
      }
      logStream?.end();
      logStream = undefined;
    };

    /**
     * Bounded queue for output produced while the old stream closes.
     *
     * Keeping the *newest* output matters: the tail is what an operator reads
     * after a crash. The queue is capped so a stalled disk cannot move the
     * unbounded buffer from the stream into this array.
     */
    const enqueueRotated = (payload: string): void => {
      const size = Buffer.byteLength(payload);
      while (rotationQueueBytes + size > MAX_PENDING_LOG_BYTES && rotationQueue.length > 0) {
        const dropped = rotationQueue.shift();
        if (dropped === undefined) break;
        rotationQueueBytes -= Buffer.byteLength(dropped);
      }
      if (rotationQueueBytes + size > MAX_PENDING_LOG_BYTES) return;
      rotationQueue.push(payload);
      rotationQueueBytes += size;
    };

    /** Open the replacement only once the previous descriptor is closed. */
    const finishRotation = (): void => {
      rotating = false;
      resumeBackpressure();
      if (!logActive) {
        rotationQueue.length = 0;
        rotationQueueBytes = 0;
        return;
      }
      const replacement = openLogStream("w");
      logStream = replacement;
      logBytes = 0;
      const queued = rotationQueue.splice(0);
      rotationQueueBytes = 0;
      // Replay through the same cap check: the burst that arrived while the old
      // stream closed can itself outgrow the cap and need another rotation.
      for (const payload of queued) appendRedactedLog(payload);
      if (closeLogRequested && !rotating) {
        closeLogRequested = false;
        const current = logStream;
        logStream = undefined;
        current?.end();
      }
    };

    /**
     * Truncate the log file once it outgrows `OPENCODE_UPSTREAM_LOG_MAX_BYTES`.
     *
     * The child appends for its whole lifetime and the same ten port names are
     * reused across gateway restarts, so an unbounded file grows forever. The old
     * stream is *ended* and awaited (`close`) before the replacement is opened with
     * `"w"`: opening the replacement first let already-buffered writes of the old
     * descriptor land after the truncation. `end()` flushes instead of dropping
     * the newest output, which `destroy()` would have lost.
     */
    const rotateLog = (): void => {
      const previous = logStream;
      if (previous === undefined) return;
      rotating = true;
      logStream = undefined;
      logBytes = 0;
      if (previous.closed) queueMicrotask(finishRotation);
      else previous.once("close", finishRotation);
      previous.end();
    };

    /** Append an already-redacted payload, rotating first when it would cross the cap. */
    const appendRedactedLog = (payload: string): void => {
      if (!logActive) return;
      if (rotating) {
        enqueueRotated(payload);
        return;
      }
      if (logStream === undefined) return;
      const size = Buffer.byteLength(payload);
      const cap = this.#config.upstreamLogMaxBytes;
      // A single chunk larger than the cap is still written whole; the next one
      // rotates, so the file stays bounded by the cap plus one chunk.
      if (cap > 0 && logBytes > 0 && logBytes + size > cap) {
        rotateLog();
        enqueueRotated(payload);
        return;
      }
      appendLogPayload(payload);
    };

    /** Redact a raw chunk and append it under the cap. */
    const writeLogText = (text: string): void => {
      if (!logActive || text.length === 0) return;
      appendRedactedLog(redactUpstreamSecret(text));
    };

    /**
     * Append a chunk to the log file with the credential masked.
     *
     * Complete lines (or the bounded final partial line at flush) are redacted
     * as a unit, so a marker or credential value split across pipe writes stays
     * together. If a single line exceeds the bound, its buffered prefix is
     * redacted and written, then the rest of that line is discarded until the
     * next newline so an unmarked credential suffix cannot leak.
     */
    let pendingLogLine = "";
    let discardingLogLine = false;
    const truncatedLineNotice = `[opencode output line exceeded ${MAX_LOG_PARTIAL_LINE_CHARS} characters; truncated]\n`;
    const writeLog = (chunk: string): void => {
      if (!logActive || chunk.length === 0) return;
      let remainder = chunk;
      if (discardingLogLine) {
        const newline = remainder.indexOf("\n");
        if (newline === -1) return;
        discardingLogLine = false;
        writeLogText(truncatedLineNotice);
        remainder = remainder.slice(newline + 1);
      }
      pendingLogLine += remainder;
      for (;;) {
        const newline = pendingLogLine.indexOf("\n");
        if (newline === -1) break;
        const line = pendingLogLine.slice(0, newline + 1);
        pendingLogLine = pendingLogLine.slice(newline + 1);
        if (discardingLogLine) {
          discardingLogLine = false;
          writeLogText(truncatedLineNotice);
        } else {
          writeLogText(line);
        }
      }
      if (!discardingLogLine && pendingLogLine.length > MAX_LOG_PARTIAL_LINE_CHARS) {
        writeLogText(pendingLogLine);
        pendingLogLine = "";
        discardingLogLine = true;
      }
    };
    /** Flush the final partial line, redacted as a unit. */
    const flushLog = (): void => {
      if (!logActive) return;
      if (discardingLogLine) {
        discardingLogLine = false;
        writeLogText(truncatedLineNotice);
      }
      if (pendingLogLine.length > 0) {
        const tail = pendingLogLine;
        pendingLogLine = "";
        writeLogText(tail);
      }
    };

    /**
     * Outcome of each `finish()` call, oldest first.
     *
     * The `exit` handler must know whether *this* spawn produced the promise
     * result: a child killed because readiness timed out or the spawn was
     * abandoned must not run `#onChildExit`, which would report a crash for a
     * process the gateway terminated itself.
     */
    const outcomes: boolean[] = [];

    return await new Promise<SpawnResult>((resolve, reject) => {
      let settled = false;
      const stdout = new OutputTail(OUTPUT_TAIL_CHARS);
      const stderr = new OutputTail(OUTPUT_TAIL_CHARS);

      const finish = (error?: Error, value?: SpawnResult): void => {
        if (settled) return;
        settled = true;
        outcomes.push(value !== undefined);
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
              `stderr: ${redactUpstreamSecret(stderr.text.trim().slice(-500))}`,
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
        // The log file is the exposure path: the readiness scan below keeps the
        // raw chunk (it has to parse the password out of it), the copy on disk
        // must not contain it.
        writeLog(chunk);
        if (!settled) inspect(chunk, stdout);
      });
      child.stderr.on("data", (chunk: string) => {
        writeLog(chunk);
        // The stderr ring buffer is fed for the whole lifetime of the child, not
        // only while waiting for readiness: an operator needs the reason a
        // long-running server died, not just the reason a start failed.
        // Redacted at push time as defence in depth; a marker split across two
        // chunks is only caught by the `status()` pass.
        this.#stderrTail.push(redactUpstreamSecret(chunk));
        if (!settled) inspect(chunk, stderr);
      });

      // A failed spawn emits `error` and `close`, never `exit`: without this the
      // log descriptor stayed open and the dead child stayed in
      // `#liveChildren`, where the exit hook would later `kill()` the stale
      // handle for the lifetime of the process.
      child.once("error", (error) => {
        this.#liveChildren.delete(child);
        flushLog();
        endLog();
        finish(error);
        this.#releaseExitHookIfIdle();
      });
      child.once("exit", (code, signal) => {
        flushLog();
        endLog();
        const wasHandedOff = outcomes.shift() ?? false;
        if (!settled) {
          finish(
            new Error(
              `OpenCode server exited before becoming ready (code=${code ?? "null"}, signal=${signal ?? "null"}). ` +
                `stderr: ${redactUpstreamSecret(stderr.text.trim().slice(-500))}`,
            ),
          );
          this.#releaseExitHookIfIdle();
          return;
        }
        if (wasHandedOff) this.#onChildExit(child, code, signal);
        this.#releaseExitHookIfIdle();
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

  /**
   * Drop this instance from the exit-hook registry once it owns no child.
   *
   * The hook exists to SIGKILL a live child at process exit, so an instance with
   * nothing left to kill has no reason to be retained. Without this, every
   * instance a long-lived host builds and disposes with `stop()` (which is
   * deliberately non-terminal) stayed in the static set forever, holding its
   * config, logger, metrics and stderr tail.
   *
   * Idempotent, and `#installExitHook()` re-adds the instance on the next spawn.
   */
  #releaseExitHookIfIdle(): void {
    if (this.#liveChildren.size > 0 || this.#starting !== undefined) return;
    UpstreamProcess.#liveInstances.delete(this);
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
    this.#forgetRemembered();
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
  markStale(reason: string, generation?: number): void {
    if (generation !== undefined && this.#endpoint?.generation !== generation) {
      this.#log.debug(
        { reason, generation, current: this.#endpoint?.generation },
        "ignoring a stale signal from a replaced endpoint",
      );
      return;
    }
    const stale = this.#endpoint;
    this.#endpoint = undefined;
    this.#forgetRemembered();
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

/**
 * Message for a server that answers 401/403 (or a 400 challenge).
 *
 * The old boolean probe reported that as "not reachable", which sent operators
 * looking for a network problem instead of the credential mismatch that caused it.
 */
function unauthorizedMessage(url: string): string {
  const displayUrl = displayUpstreamUrl(url);
  return (
    `The OpenCode server at ${displayUrl} rejected the gateway credentials (HTTP 401). ` +
    "Set OPENCODE_SERVER_PASSWORD to the password printed by `opencode serve`."
  );
}

export function authHeaders(password: string | undefined): Record<string, string> {
  if (!password) return {};
  const token = Buffer.from(`opencode:${password}`, "utf8").toString("base64");
  return { authorization: `Basic ${token}` };
}

/** Strip userinfo, query and fragment before a URL reaches logs or errors. */
function displayUpstreamUrl(raw: string | undefined): string | undefined {
  if (raw === undefined) return undefined;
  try {
    const parsed = new URL(raw);
    parsed.username = "";
    parsed.password = "";
    parsed.search = "";
    parsed.hash = "";
    return parsed.toString().replace(/\/+$/, "");
  } catch {
    return raw.split("?")[0]?.replace(/\/\/[^/@]*@/, "//");
  }
}
