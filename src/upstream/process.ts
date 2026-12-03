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

    if (this.#config.upstreamUrl) {
      const endpoint: UpstreamEndpoint = {
        url: this.#config.upstreamUrl.replace(/\/+$/, ""),
        password: this.#config.upstreamPassword,
        source: "env",
      };
      if (await this.#probe(endpoint)) {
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

    const discovered = await this.#discover();
    if (discovered) {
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
    if (!this.#binary) {
      this.#binary = this.#findBinary(this.#config.upstreamBin);
    }
    if (!this.#binary) {
      throw new Error(
        "OpenCode CLI executable not found. Set OPENCODE_BIN to the full path of the opencode binary.",
      );
    }

    const logDir = path.join(this.#config.dataDir, "logs");
    fs.mkdirSync(logDir, { recursive: true });
    fs.mkdirSync(this.#config.workdir, { recursive: true });

    const attempts = 10;
    let lastError = "unknown error";

    for (let attempt = 0; attempt < attempts; attempt += 1) {
      const port = this.#config.upstreamPort + attempt;
      try {
        const spawned = await this.#spawnOnPort(port, logDir);
        // Track the child so `stop()` and shutdown can terminate it; without
        // this every restart would leak a server process and its port.
        this.#adopt(spawned.child);
        this.#installExitHook();
        return spawned;
      } catch (error) {
        lastError = error instanceof Error ? error.message : String(error);
        if (!/EADDRINUSE|address already in use|port/i.test(lastError)) throw error;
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
   */
  #installExitHook(): void {
    if (this.#exitHookInstalled) return;
    this.#exitHookInstalled = true;
    process.once("exit", () => {
      const child = this.#child;
      if (!child || child.exitCode !== null) return;
      try {
        child.kill("SIGKILL");
      } catch {
        /* nothing more we can do at exit time */
      }
    });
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

export function authHeaders(password: string | undefined): Record<string, string> {
  if (!password) return {};
  const token = Buffer.from(`opencode:${password}`, "utf8").toString("base64");
  return { authorization: `Basic ${token}` };
}