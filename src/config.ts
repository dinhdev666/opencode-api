/**
 * Process configuration, derived from environment variables.
 *
 * Every option has a safe default so the gateway can be started with nothing
 * but an API key configured.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

export interface Config {
  readonly host: string;
  readonly port: number;
  readonly bodyLimitBytes: number;
  readonly trustProxy: boolean;

  /** API keys accepted from callers. Never empty: the built-in default applies. */
  readonly apiKeys: readonly string[];
  /**
   * True when the published built-in development key is among the accepted keys
   * — either because nothing was configured (so the default was installed) or
   * because the caller listed it explicitly, as `.env.example` ships it.
   */
  readonly usingDefaultApiKey: boolean;
  readonly allowNoAuth: boolean;
  readonly metricsPublic: boolean;
  /**
   * Dedicated scrape credential for `GET /metrics`.
   *
   * When set, the endpoint requires it (timing-safe compare) even with
   * `metricsPublic` enabled, so a scraper never needs a general-purpose API key.
   */
  readonly metricsToken?: string;
  /** Requests per minute allowed per API key; `0` disables the limiter. */
  readonly rateLimitRpm: number;
  /** Burst capacity per API key; `0` derives `max(1, ceil(rpm / 6))`. */
  readonly rateLimitBurst: number;
  readonly corsOrigins: readonly string[];

  /** Explicit upstream server. When unset the gateway spawns or discovers one. */
  readonly upstreamUrl?: string;
  readonly upstreamPassword?: string;
  readonly upstreamAutostart: boolean;
  readonly upstreamBin?: string;
  readonly upstreamHost: string;
  readonly upstreamPort: number;
  readonly upstreamExtraArgs: readonly string[];
  readonly upstreamStartTimeoutMs: number;
  readonly upstreamRequestTimeoutMs: number;
  readonly upstreamFirstTokenTimeoutMs: number;

  /** Directory handed to OpenCode as the session location. */
  readonly workdir: string;
  /** Default agent used for API-driven turns. */
  readonly agent: string;
  /** Optional permission ruleset applied to every API session, as JSON. */
  readonly agentPermissions?: readonly { action: string; resource: string; effect: string }[];
  readonly agentMaxSteps?: number;

  readonly dataDir: string;
  readonly sessionCacheEnabled: boolean;
  readonly sessionTtlMs: number;
  readonly sessionMaxEntries: number;
  readonly sessionPersist: boolean;

  readonly modelCacheTtlMs: number;
  /** Optional alias map, e.g. `{"gpt-4o":"opencode/big-pickle"}`. */
  readonly modelAliases?: Readonly<Record<string, string>>;

  readonly allowLocalFiles: boolean;
  readonly allowedFileRoots: readonly string[];
  readonly allowRemoteMediaUrls: boolean;
  readonly allowPrivateMediaUrls: boolean;
  readonly maxAttachmentBytes: number;
  readonly maxAttachments: number;
  readonly mediaFetchTimeoutMs: number;

  readonly reasoningDefault: "off" | "on-request" | "always";
  /**
   * When a request declares client tools, deny OpenCode's built-in tools for
   * that session so the model answers with a bridged tool call instead of
   * reaching for its own shell/web tools.
   */
  readonly toolBridgeDenyNativeTools: boolean;
  readonly exposeNativeTools: boolean;
  readonly nativeToolEventName: string;
  /**
   * Where the OpenAI chat adapter reports thinking output.
   * `reasoning_content` (DeepSeek-compatible) or `both` (adds a `reasoning` alias).
   */
  readonly reasoningField: "reasoning_content" | "both";

  readonly logLevel: string;
  readonly logPretty: boolean;
  readonly metricsEnabled: boolean;
  readonly instanceId: string;
}

/**
 * Built-in development API key.
 *
 * Used when neither `OPENCODE_API_KEYS` nor `OPENCODE_API_KEY` is configured so
 * the gateway works immediately after `pnpm install`. It is public knowledge:
 * replace it (or set `OPENCODE_ALLOW_NO_AUTH=true` on a trusted host) before
 * exposing the port to anything but localhost.
 */
export const DEFAULT_API_KEY = "sk-dummy-123";

function env(name: string): string | undefined {
  const raw = process.env[name];
  if (raw === undefined) return undefined;
  const trimmed = raw.trim();
  return trimmed === "" ? undefined : trimmed;
}

function envStr(name: string, fallback: string): string {
  return env(name) ?? fallback;
}

function envOptStr(name: string): string | undefined {
  return env(name);
}

/**
 * Warn about an environment value that cannot be parsed.
 *
 * Configuration is resolved before the process logger exists, so this writes to
 * the console directly. The variable name is logged; the value is not, because
 * an operator can put secrets in the wrong variable.
 */
function warnInvalidEnv(name: string, fallback?: number): void {
  const suffix = fallback === undefined ? "" : `; using the default (${fallback})`;
  console.warn(`opencode-api: ignoring invalid value for ${name}${suffix}`);
}

/**
 * Parse a whole integer string.
 *
 * `Number.parseInt` accept any numeric prefix, so `"10m"` became 10 and
 * `"0x1000"` became 0: a typo silently misconfigured a timeout or a size cap.
 * Only a string made up entirely of an optional sign and decimal digits is
 * accepted here.
 */
function parseStrictInt(raw: string): number | undefined {
  if (!/^-?\d+$/.test(raw)) return undefined;
  const parsed = Number(raw);
  return Number.isSafeInteger(parsed) ? parsed : undefined;
}

function envInt(name: string, fallback: number, min = Number.NEGATIVE_INFINITY, max = Number.POSITIVE_INFINITY): number {
  const raw = env(name);
  if (raw === undefined) return fallback;
  const parsed = parseStrictInt(raw);
  if (parsed === undefined) {
    warnInvalidEnv(name, fallback);
    return fallback;
  }
  return Math.min(max, Math.max(min, parsed));
}

function envBool(name: string, fallback: boolean): boolean {
  const raw = env(name)?.toLowerCase();
  if (raw === undefined) return fallback;
  if (["1", "true", "yes", "on", "enabled"].includes(raw)) return true;
  if (["0", "false", "no", "off", "disabled"].includes(raw)) return false;
  return fallback;
}

function envList(name: string): string[] {
  const raw = env(name);
  if (raw === undefined) return [];
  return raw
    .split(",")
    .map((part) => part.trim())
    .filter((part) => part.length > 0);
}

/** Resolve a possibly-relative path against the current working directory. */
export function resolvePath(value: string): string {
  const expanded = value.startsWith("~") ? path.join(os.homedir(), value.slice(1)) : value;
  return path.resolve(expanded);
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * Parse the agent permission ruleset.
 *
 * Only "unset" yields `undefined`: a set variable whose JSON is not an array of
 * rule objects used to be ignored, which silently dropped an intended `deny`
 * rule. It is now a startup error. A rule without an explicit `effect` defaults
 * to `ask`, never `allow`.
 */
function parsePermissions(): Config["agentPermissions"] {
  const raw = env("OPENCODE_AGENT_PERMISSIONS");
  if (raw === undefined) return undefined;

  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error("OPENCODE_AGENT_PERMISSIONS must be valid JSON: an array of {action, resource, effect} rules.");
  }
  if (!Array.isArray(parsed)) {
    throw new Error("OPENCODE_AGENT_PERMISSIONS must be a JSON array of {action, resource, effect} rules.");
  }

  const rules = parsed.map((entry, index) => {
    if (!isPlainObject(entry)) {
      throw new Error(`OPENCODE_AGENT_PERMISSIONS[${index}] must be an object with action, resource and effect.`);
    }
    for (const key of ["action", "resource", "effect"] as const) {
      const value = entry[key];
      if (value !== undefined && typeof value !== "string") {
        throw new Error(`OPENCODE_AGENT_PERMISSIONS[${index}].${key} must be a string.`);
      }
    }
    return {
      action: typeof entry["action"] === "string" ? entry["action"] : "*",
      resource: typeof entry["resource"] === "string" ? entry["resource"] : "*",
      effect: typeof entry["effect"] === "string" ? entry["effect"] : "ask",
    };
  });

  return rules;
}

/**
 * Parse the model alias map.
 *
 * As with the permission rules, valid JSON of the wrong shape is a startup
 * error instead of a silent no-op.
 */
function parseAliases(): Record<string, string> | undefined {
  const raw = env("OPENCODE_MODEL_ALIASES");
  if (raw === undefined) return undefined;

  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error('OPENCODE_MODEL_ALIASES must be valid JSON: an object of { alias: "provider/model" }.');
  }
  if (!isPlainObject(parsed)) {
    throw new Error('OPENCODE_MODEL_ALIASES must be a JSON object of { alias: "provider/model" }.');
  }

  const entries: Array<readonly [string, string]> = [];
  for (const [key, value] of Object.entries(parsed)) {
    if (typeof value !== "string" || value.trim() === "") {
      throw new Error(`OPENCODE_MODEL_ALIASES["${key}"] must be a non-empty "provider/model" string.`);
    }
    entries.push([key, value]);
  }
  // `Object.fromEntries` defines own properties, so a `__proto__` alias cannot
  // mutate the prototype of the returned map.
  return Object.fromEntries(entries);
}

let cached: Config | undefined;
export function loadConfig(overrides: Partial<Config> = {}): Config {
  if (cached && Object.keys(overrides).length === 0) return cached;

  const dataDir = resolvePath(envStr("OPENCODE_DATA_DIR", path.join(process.cwd(), ".opencode-api")));
  const workdir = resolvePath(envStr("OPENCODE_WORKDIR", path.join(dataDir, "workspace")));
  const allowedRoots = envList("OPENCODE_ALLOWED_FILE_ROOTS").map(resolvePath);
  if (allowedRoots.length === 0) allowedRoots.push(workdir);

  const apiKeys = envList("OPENCODE_API_KEYS");
  const singleKey = envOptStr("OPENCODE_API_KEY");
  if (singleKey !== undefined) apiKeys.push(singleKey);

  // An explicitly configured key set that yields nothing usable (for example
  // `OPENCODE_API_KEYS=","`) must not fall back to the published default key:
  // the operator believes the gateway is protected while `sk-dummy-123` is
  // accepted. Only a genuinely unset/empty variable uses the default.
  const keysConfigured = env("OPENCODE_API_KEYS") !== undefined || singleKey !== undefined;
  if (apiKeys.length === 0 && keysConfigured) {
    throw new Error(
      "OPENCODE_API_KEYS/OPENCODE_API_KEY is set but contains no usable key. " +
        "Provide at least one non-empty key, or unset the variable to use the built-in development key.",
    );
  }

  // The gateway always accepts at least one key, so it starts out of the box.
  // `sk-dummy-123` is a well-known development placeholder: anyone who can reach
  // the port can use it, so it must be replaced before exposing the gateway.
  if (apiKeys.length === 0) apiKeys.push(DEFAULT_API_KEY);

  // Installing the default is not the same as accepting it: `.env.example`
  // ships `OPENCODE_API_KEYS=sk-dummy-123`, so the documented `pnpm setup` flow
  // configures the published key explicitly. Both cases must warn, otherwise a
  // caller probing a real installation never learns that the gateway accepts a
  // key that ships with the project.
  const usingDefaultApiKey = apiKeys.includes(DEFAULT_API_KEY);

  const config: Config = {
    host: envStr("HOST", "127.0.0.1"),
    port: envInt("PORT", 20123, 1, 65_535),
    bodyLimitBytes: envInt("OPENCODE_MAX_BODY_BYTES", 64 * 1024 * 1024, 1024),
    trustProxy: envBool("OPENCODE_TRUST_PROXY", false),

    apiKeys: Object.freeze(apiKeys),
    usingDefaultApiKey,
    allowNoAuth: envBool("OPENCODE_ALLOW_NO_AUTH", false),
    metricsPublic: envBool("OPENCODE_METRICS_PUBLIC", false),
    metricsToken: envOptStr("OPENCODE_METRICS_TOKEN"),
    rateLimitRpm: envInt("OPENCODE_RATE_LIMIT_RPM", 0, 0),
    rateLimitBurst: envInt("OPENCODE_RATE_LIMIT_BURST", 0, 0),
    corsOrigins: Object.freeze(envList("OPENCODE_CORS_ORIGINS")),

    upstreamUrl: envOptStr("OPENCODE_SERVER_URL"),
    upstreamPassword: envOptStr("OPENCODE_SERVER_PASSWORD"),
    upstreamAutostart: envBool("OPENCODE_AUTOSTART", true),
    upstreamBin: envOptStr("OPENCODE_BIN"),
    upstreamHost: envStr("OPENCODE_INTERNAL_HOST", "127.0.0.1"),
    upstreamPort: envInt("OPENCODE_INTERNAL_PORT", 20124, 1, 65_535),
    upstreamExtraArgs: Object.freeze(envList("OPENCODE_SERVER_ARGS")),
    upstreamStartTimeoutMs: envInt("OPENCODE_START_TIMEOUT_MS", 30_000, 1000),
    upstreamRequestTimeoutMs: envInt("OPENCODE_REQUEST_TIMEOUT_MS", 600_000, 1000),
    upstreamFirstTokenTimeoutMs: envInt("OPENCODE_FIRST_TOKEN_TIMEOUT_MS", 180_000, 1000),

    workdir,
    agent: envStr("OPENCODE_AGENT", "build"),
    agentPermissions: parsePermissions(),
    agentMaxSteps: (() => {
      const raw = env("OPENCODE_AGENT_MAX_STEPS");
      if (raw === undefined) return undefined;
      const parsed = parseStrictInt(raw);
      if (parsed === undefined || parsed <= 0) {
        warnInvalidEnv("OPENCODE_AGENT_MAX_STEPS");
        return undefined;
      }
      return parsed;
    })(),

    dataDir,
    sessionCacheEnabled: envBool("OPENCODE_SESSION_CACHE", true),
    sessionTtlMs: envInt("OPENCODE_SESSION_TTL_MS", 30 * 60_000, 1000),
    sessionMaxEntries: envInt("OPENCODE_SESSION_MAX", 500, 1),
    sessionPersist: envBool("OPENCODE_SESSION_PERSIST", false),

    modelCacheTtlMs: envInt("OPENCODE_MODEL_CACHE_TTL_MS", 300_000, 1000),
    modelAliases: parseAliases(),

    allowLocalFiles: envBool("OPENCODE_ALLOW_LOCAL_FILES", false),
    allowedFileRoots: Object.freeze(allowedRoots),
    allowRemoteMediaUrls: envBool("OPENCODE_ALLOW_REMOTE_MEDIA_URLS", true),
    // Off by default: enabling it lets any authenticated caller make the gateway
    // fetch loopback, private-range and cloud-metadata addresses (SSRF). Set
    // OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=true only when every URL source is trusted.
    allowPrivateMediaUrls: envBool("OPENCODE_ALLOW_PRIVATE_MEDIA_URLS", false),
    maxAttachmentBytes: envInt("OPENCODE_MAX_ATTACHMENT_BYTES", 20 * 1024 * 1024, 1),
    maxAttachments: envInt("OPENCODE_MAX_ATTACHMENTS", 16, 1),
    mediaFetchTimeoutMs: envInt("OPENCODE_MEDIA_FETCH_TIMEOUT_MS", 15_000, 100),

    reasoningDefault: (() => {
      const raw = envStr("OPENCODE_REASONING_DEFAULT", "on-request").toLowerCase();
      return raw === "off" || raw === "always" ? raw : "on-request";
    })(),
    exposeNativeTools: envBool("OPENCODE_EXPOSE_NATIVE_TOOLS", false),
    toolBridgeDenyNativeTools: envBool("OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS", true),
    nativeToolEventName: envStr("OPENCODE_NATIVE_TOOL_EVENT", "opencode.tool_call"),
    reasoningField: envStr("OPENCODE_REASONING_FIELD", "reasoning_content").toLowerCase() === "both" ? "both" : "reasoning_content",

    logLevel: envStr("OPENCODE_LOG_LEVEL", "info"),
    logPretty: envBool("OPENCODE_LOG_PRETTY", process.stdout.isTTY === true),
    metricsEnabled: envBool("OPENCODE_METRICS_ENABLED", true),
    instanceId: envStr("OPENCODE_INSTANCE_ID", `opencode-api-${process.pid}`),
  };

  const merged = { ...config, ...overrides };
  if (Object.keys(overrides).length === 0) cached = merged;
  return merged;
}

/** Reset the memoised configuration. Test-only helper. */
export function resetConfigCache(): void {
  cached = undefined;
}

export function ensureDataDirs(config: Config): void {
  for (const dir of [config.dataDir, config.workdir]) {
    fs.mkdirSync(dir, { recursive: true });
  }
}

/** True when the gateway enforces authentication. */
export function authRequired(config: Config): boolean {
  return !config.allowNoAuth;
}
