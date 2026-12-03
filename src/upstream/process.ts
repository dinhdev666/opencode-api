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
}

interface SpawnResult {
  endpoint: UpstreamEndpoint;
  child: SpawnedChild;
}

const LISTEN_PATTERN = /server listening on\s+(https?:\/\/\S+)/i;
const PASSWORD_PATTERN = /server password\s+(\S+)/i;
const VERSION_PATTERN = /opencode\s+v?(\d+\.\d+\.\d+\S*)/i;

export class UpstreamProcess {
  readonly #config: Config;
  readonly #log: Logger;
  readonly #metrics: Metrics;
  readonly #spawnChild: SpawnChildFn;
  readonly #findBinary: (explicit?: string) => string | undefined;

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
  #exitHookInstalled = false;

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
    this.#endpoint = undefined;
  }

  async stop(): Promise<void> {
    this.#stopping = true;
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
        this.#metrics.upstreamRestarts.inc({ reason: "spawn" });
        this.#log.info(
          { url: spawned.endpoint.url, pid: spawned.endpoint.pid, binary: this.#binary },
          "started private OpenCode server",
        );
        return spawned.endpoint;
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        failures.push(`spawn failed: ${message}`);
        this.#log.warn({ err: message }, "could not start private OpenCode server; trying discovery");
      }
    }

    // A shutdown that arrived while the spawn was failing must not spend another
    // probe budget on discovery, and must not publish an endpoint afterwards.
    this.#assertNotTerminated();

    const discovered = await this.#discover();
    if (discovered) {
      this.#assertNotTerminated();
      this.#endpoint = discovered;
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
      const stdout: string[] = [];
      const stderr: string[] = [];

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
              `stderr: ${stderr.join("").trim().slice(-500)}`,
          ),
        );
      }, this.#config.upstreamStartTimeoutMs);

      const inspect = (chunk: string, sink: string[]): void => {
        sink.push(chunk);
        const combined = sink.join("");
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
        inspect(chunk, stdout);
      });
      child.stderr.on("data", (chunk: string) => {
        logStream.write(chunk);
        inspect(chunk, stderr);
      });

      child.once("error", (error) => finish(error));
      child.once("exit", (code, signal) => {
        logStream.end();
        if (!settled) {
          finish(
            new Error(
              `OpenCode server exited before becoming ready (code=${code ?? "null"}, signal=${signal ?? "null"}). ` +
                `stderr: ${stderr.join("").trim().slice(-500)}`,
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
    if (this.#exitHookInstalled) return;
    this.#exitHookInstalled = true;
    process.once("exit", () => {
      this.#killLiveChildren();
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