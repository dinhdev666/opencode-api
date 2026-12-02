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
  /** True when no key was configured and the built-in development key is in use. */
  readonly usingDefaultApiKey: boolean;
  readonly allowNoAuth: boolean;
  readonly metricsPublic: boolean;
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

function envInt(name: string, fallback: number, min = Number.NEGATIVE_INFINITY, max = Number.POSITIVE_INFINITY): number {
  const raw = env(name);
  if (raw === undefined) return fallback;
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isFinite(parsed)) return fallback;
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

function parsePermissions(): Config["agentPermissions"] {
  const raw = env("OPENCODE_AGENT_PERMISSIONS");
  if (raw === undefined) return undefined;
  try {
    const parsed: unknown = JSON.parse(raw);
    if (!Array.isArray(parsed)) return undefined;
    const rules = parsed
      .filter((entry): entry is Record<string, unknown> => typeof entry === "object" && entry !== null)
      .map((entry) => ({
        action: String(entry["action"] ?? "*"),
        resource: String(entry["resource"] ?? "*"),
        effect: String(entry["effect"] ?? "allow"),
      }));
    return rules.length > 0 ? rules : undefined;
  } catch {
    throw new Error("OPENCODE_AGENT_PERMISSIONS must be a JSON array of {action, resource, effect} rules.");
  }
}

function parseAliases(): Record<string, string> | undefined {
  const raw = env("OPENCODE_MODEL_ALIASES");
  if (raw === undefined) return undefined;
  try {
    const parsed: unknown = JSON.parse(raw);
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return undefined;
    const entries = Object.entries(parsed as Record<string, unknown>)
      .filter(([, value]) => typeof value === "string")
      .map(([key, value]) => [key, value as string] as const);
    return entries.length > 0 ? Object.fromEntries(entries) : undefined;
  } catch {
    throw new Error("OPENCODE_MODEL_ALIASES must be a JSON object of { alias: \"provider/model\" }.");
  }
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

  // The gateway always accepts at least one key, so it starts out of the box.
  // `sk-dummy-123` is a well-known development placeholder: anyone who can reach
  // the port can use it, so it must be replaced before exposing the gateway.
  const usingDefaultApiKey = apiKeys.length === 0;
  if (usingDefaultApiKey) apiKeys.push(DEFAULT_API_KEY);

  const config: Config = {
    host: envStr("HOST", "127.0.0.1"),
    port: envInt("PORT", 20123, 1, 65_535),
    bodyLimitBytes: envInt("OPENCODE_MAX_BODY_BYTES", 64 * 1024 * 1024, 1024),
    trustProxy: envBool("OPENCODE_TRUST_PROXY", false),

    apiKeys: Object.freeze(apiKeys),
    usingDefaultApiKey,
    allowNoAuth: envBool("OPENCODE_ALLOW_NO_AUTH", false),
    metricsPublic: envBool("OPENCODE_METRICS_PUBLIC", false),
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
      const parsed = Number.parseInt(raw, 10);
      return Number.isFinite(parsed) && parsed > 0 ? parsed : undefined;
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
    allowPrivateMediaUrls: envBool("OPENCODE_ALLOW_PRIVATE_MEDIA_URLS", true),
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
