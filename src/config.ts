/**
 * Process configuration, derived from environment variables.
 *
 * Every option has a safe default so the gateway can be started with nothing
 * but an API key configured.
 */
import { createHash } from "node:crypto";
import fs from "node:fs";
import { isIP } from "node:net";
import os from "node:os";
import path from "node:path";
import { DEFAULT_DRAIN_MS } from "./http/shutdown.js";
import { DEFAULT_DRAIN_TIMEOUT_MS } from "./http/sse.js";
import { isRecord } from "./util.js";

/**
 * One optional per-key policy tier.
 *
 * Every field is optional; an absent field leaves the corresponding global
 * setting in force. Policy identifiers are caller fingerprints, never raw keys:
 * `credentialFingerprint()` is the single hash used by authentication, the
 * usage ledger and this map.
 */
export interface KeyPolicy {
  /**
   * Sustained requests per minute for this caller. A positive value replaces
   * the global `OPENCODE_RATE_LIMIT_RPM` for the key; `0` or an absent value
   * inherits it. A policy can therefore tighten or raise one caller's budget
   * without weakening the deployment default or disabling it.
   */
  readonly rpm?: number;
  /** Bucket capacity for this caller; `0` or absent derives from the rpm. */
  readonly burst?: number;
  /**
   * Model references this caller may use. Omitted means no model restriction;
   * an empty array allows none. Entries match a canonical `provider/model` id,
   * a bare model id, an alias, or any of those with a `#variant` suffix. A
   * request outside the list answers `400 key_model_denied` (`param: "model"`),
   * the same status and envelope as the deployment-wide `model_disabled` check.
   */
  readonly models?: readonly string[];
  /**
   * Maximum model-executing POSTs in flight for this fingerprint. A request is
   * admitted only while the current count is below this bound.
   */
  readonly maxConcurrent?: number;
  /**
   * Cumulative token budget, counted as input + output + reasoning tokens from
   * the usage ledger. Cache read/write tokens are accounted separately and do
   * not consume it. Once the recorded total reaches the budget, new model POSTs
   * answer `429 key_budget_exceeded`; `DELETE /admin/usage` resets the ledger.
   */
  readonly tokenBudget?: number;
  /**
   * Cumulative provider-reported cost budget in the ledger's cost unit. Once
   * the recorded total reaches the budget, new model POSTs answer
   * `429 key_budget_exceeded`; `DELETE /admin/usage` resets the ledger.
   */
  readonly costBudget?: number;
}

export interface Config {
  readonly host: string;
  readonly port: number;
  readonly bodyLimitBytes: number;
  /** Wall-clock bound, in milliseconds, on receiving one request body. */
  readonly bodyTimeoutMs: number;
  /** Hard cap on one JSON response read from the OpenCode upstream. */
  readonly maxUpstreamResponseBytes: number;
  /**
   * Bound, in milliseconds, on the graceful HTTP drain during shutdown.
   *
   * Fastify's `close()` waits for in-flight requests, and one SSE completion can
   * hold it open for the whole upstream timeout budget, so the drain is bounded:
   * when the deadline expires the remaining connections are force-closed and the
   * spawned `opencode serve` child still stops. `0` closes immediately.
   */
  readonly drainMs: number;
  /**
   * Interval, in milliseconds, of the SSE `: keep-alive` comment frames; `0`
   * disables them.
   *
   * The default matches `SseWriter`'s own (15 s). Lower it when a proxy in front
   * of the gateway drops a connection that stays idle for less than that; a
   * non-zero value is clamped to the documented `[1000, 600000]` range.
   */
  readonly sseHeartbeatMs: number;
  /**
   * Longest one backpressure `drain()` waits, in milliseconds, before the SSE
   * writer marks itself stalled, closes the stream and aborts `closedSignal`.
   *
   * `0` resolves immediately; the ceiling matches `OPENCODE_DRAIN_MS`.
   */
  readonly sseDrainTimeoutMs: number;
  /**
   * Fastify's `trustProxy` value: `false` (never trust `x-forwarded-*`),
   * `true` (trust every hop), a non-negative hop count, or a list of trusted
   * IPs/CIDRs. `true` and a hop count let the caller influence `request.ip`,
   * which is the identity the credential-less rate-limit bucket uses, so the
   * documented option for a real deployment is the CIDR list.
   */
  readonly trustProxy: boolean | number | readonly string[];

  /** API keys accepted from callers. Never empty: the built-in default applies. */
  readonly apiKeys: readonly string[];
  /**
   * Optional dedicated operator credential for `/admin` and `/admin/*`.
   *
   * Empty by default, in which case a general API key keeps working. When
   * non-empty, those routes accept only one of these keys, so a tenant key
   * cannot restart the shared upstream or wipe the session cache.
   */
  readonly adminApiKeys: readonly string[];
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
  /**
   * Optional per-key policy tiers, normalised to non-reversible caller
   * fingerprints (`key:<16 hex>`) as the map keys.
   *
   * Literal configured API keys in `OPENCODE_KEY_POLICIES` never survive
   * parsing: they are hashed into the same fingerprint namespace `/admin/usage`
   * reports, so configuration, logs and admin responses cannot echo a raw key
   * through a policy entry. Unset keeps every caller on the global settings.
   */
  readonly keyPolicies?: Readonly<Record<string, KeyPolicy>>;
  /**
   * Sustained scrapes per minute allowed for an anonymous `GET /metrics`.
   *
   * Independent of `rateLimitRpm` on purpose: an operator who lowers the request
   * limit to protect upstream quota must not also throttle metrics collection,
   * which is the one caller the dedicated `OPENCODE_METRICS_TOKEN` exists to keep
   * out of the general-key budget. `0` (the default) keeps the documented floor of
   * 60 rpm; any non-zero value is clamped up to that floor, so the bucket can
   * never become weaker than the documented always-on limiter.
   */
  readonly metricsRateLimitRpm: number;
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
  /**
   * How long a turn keeps consuming after the upstream event stream reconnected.
   *
   * The stream is volatile and a mid-turn gap may still deliver the terminal frame
   * inside this window, so the turn completes normally instead of failing with
   * `503 event_stream_lost`. Bounded by the remaining request budget.
   */
  readonly eventGraceMs: number;
  /**
   * Frames one completion may hold for a consumer that stopped reading.
   *
   * Past this bound the turn fails through the `event_stream_lost` path, because a
   * frame that was not queued leaves a gap. Far above any legitimate burst.
   */
  readonly queueMaxEvents: number;
  /**
   * Largest `thinking.budget_tokens` `/v1/messages` accepts; `0` (the default)
   * accepts any value.
   *
   * The budget is only consumed as an effort bucket, so an absurd figure is
   * silently treated as `max` unless the operator caps it; a value above the cap
   * answers `400 invalid_request` naming `thinking.budget_tokens`.
   */
  readonly maxThinkingBudgetTokens: number;
  /**
   * Cap, in bytes, on `<dataDir>/logs/opencode-<port>.log`; `0` keeps the file
   * unbounded. The file is appended to for the whole life of the supervised
   * child (and across restarts, which reuse the same port names), so without a
   * bound continuous traffic grows it without limit.
   */
  readonly upstreamLogMaxBytes: number;
  /**
   * Minimum spacing between two `POST /admin/upstream/restart` calls, in
   * milliseconds; `0` disables the cooldown.
   *
   * An unconditional restart fails every in-flight turn of the shared upstream,
   * and with the default rate limiter off any authenticated key could cycle it
   * as fast as the network allows.
   */
  readonly upstreamRestartCooldownMs: number;

  /** Directory handed to OpenCode as the session location. */
  readonly workdir: string;
  /** Default agent used for API-driven turns. */
  readonly agent: string;
  /** Optional permission ruleset applied to every API session, as JSON. */
  readonly agentPermissions?: readonly { action: string; resource: string; effect: string }[];
  readonly agentMaxSteps?: number;

  readonly dataDir: string;
  /**
   * Optional JSONL file for the bounded recent usage history. Unset keeps the
   * ledger process-local; the file never holds a raw credential or prompt.
   */
  readonly usageLedgerPath?: string;
  /**
   * Optional JSONL file for completed idempotency responses. Unset keeps the
   * replay cache process-local; scopes use caller fingerprints, never raw keys.
   */
  readonly idempotencyPath?: string;
  readonly sessionCacheEnabled: boolean;
  readonly sessionTtlMs: number;
  readonly sessionMaxEntries: number;
  readonly sessionPersist: boolean;

  readonly modelCacheTtlMs: number;
  /** Optional alias map, e.g. `{"gpt-4o":"opencode/big-pickle"}`. */
  readonly modelAliases?: Readonly<Record<string, string>>;
  /**
   * Optional ordered fallback model references per requested model reference.
   * Used only for retryable failures before any output or prompt acceptance.
   */
  readonly modelFallbacks?: Readonly<Record<string, readonly string[]>>;
  /**
   * Model ids and/or aliases this deployment is allowed to serve.
   *
   * Empty (the default) allows every model the catalogue offers, which is the
   * shipped behaviour. A non-empty list scopes the deployment to a subset:
   * `ModelRegistry.resolve()` rejects anything else with the existing
   * `model_disabled` error — before a session is created, so a refused model
   * costs no upstream work — and the catalogue surfaces list only the allowed
   * set. An entry matches the canonical `provider/model` id, the bare model id,
   * or an alias name from `modelAliases` that resolves to the model.
   */
  readonly allowedModels: readonly string[];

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

/**
 * Stable, non-reversible caller fingerprint.
 *
 * The first 16 hex characters of a SHA-256 digest identify a configured
 * credential in the usage ledger, idempotency scopes and key-policy map without
 * retaining the credential itself. Shortening the digest keeps the identifier
 * readable in `/admin/usage` while leaving enough entropy (64 bits) for a
 * deployment-sized key set.
 */
export function credentialFingerprint(value: string): string {
  return createHash("sha256").update(value, "utf8").digest("hex").slice(0, 16);
}

/** Credential tiers the gateway accepts. */
export type CredentialTier = "api" | "admin" | "metrics";

/** A short configured credential, reported by tier and length only. */
export interface ShortCredentialWarning {
  readonly tier: CredentialTier;
  readonly length: number;
}

/** Length below which a configured secret is flagged at startup. */
export const MIN_RECOMMENDED_CREDENTIAL_LENGTH = 16;

/**
 * Short non-default credentials across every tier that accepts one.
 *
 * Admin keys (`OPENCODE_ADMIN_API_KEYS`) and the metrics token
 * (`OPENCODE_METRICS_TOKEN`) are credentials exactly like the general API keys,
 * so the startup length warning applies to all three. Only the tier and length
 * leave this function, never the value. The published default key is skipped:
 * it has its own, louder warning path.
 */
export function shortCredentialWarnings(
  config: Pick<Config, "apiKeys" | "adminApiKeys" | "metricsToken">,
): ShortCredentialWarning[] {
  const warnings: ShortCredentialWarning[] = [];
  const check = (key: string, tier: CredentialTier): void => {
    if (key === DEFAULT_API_KEY) return;
    if (key.length < MIN_RECOMMENDED_CREDENTIAL_LENGTH) warnings.push({ tier, length: key.length });
  };
  for (const key of config.apiKeys) check(key, "api");
  for (const key of config.adminApiKeys) check(key, "admin");
  if (config.metricsToken !== undefined) check(config.metricsToken, "metrics");
  return warnings;
}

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
function warnInvalidEnv(name: string, fallback?: number | string | boolean): void {
  // "the default" would be wrong for a setting whose unparsable-value fallback
  // deliberately differs from its documented default (see `envInt`'s
  // `invalidFallback`): the message names the effective value, which is what an
  // operator needs to know either way.
  const suffix = fallback === undefined ? "" : `; using ${String(fallback)} instead`;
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

/**
 * Largest delay `setTimeout` can represent.
 *
 * Node clamps anything above it to **1 ms** (with a `TimeoutOverflowWarning`), so
 * a timer-backed setting such as `OPENCODE_BODY_TIMEOUT_MS=2592000000` ("30 days"
 * — the obvious spelling of "effectively unlimited") used to accept the value and
 * then destroy every connection whose body was not complete within a
 * millisecond. The documented range is therefore bounded here rather than only in
 * prose.
 */
const MAX_TIMER_MS = 2 ** 31 - 1;

function envInt(
  name: string,
  fallback: number,
  min = Number.NEGATIVE_INFINITY,
  max = Number.POSITIVE_INFINITY,
  /**
   * Value used when the setting is present but unparsable.
   *
   * Defaults to `fallback`, which is right for an ordinary setting. It exists for
   * variables whose fallback is not a safe stand-in: `OPENCODE_RATE_LIMIT_RPM`'s
   * `0` disables the limiter, so a typo would turn the control off rather than
   * leave it at a working value.
   */
  invalidFallback = fallback,
): number {
  const raw = env(name);
  if (raw === undefined) return fallback;
  const parsed = parseStrictInt(raw);
  if (parsed === undefined) {
    // A decimal string outside the safe-integer range is still a number the
    // operator asked for: clamping it beats falling back. The fallback for
    // `OPENCODE_RATE_LIMIT_RPM` is 0, which *disables* the limiter, so an
    // absurdly large value used to switch the control off entirely.
    const numeric = /^-?\d+$/.test(raw) ? Number(raw) : Number.NaN;
    if (Number.isFinite(numeric)) {
      console.warn(`opencode-api: clamping ${name} to the documented range [${min}, ${max}]`);
      return numeric > 0 ? max : min;
    }
    warnInvalidEnv(name, invalidFallback);
    return invalidFallback;
  }
  if (parsed < min || parsed > max) {
    // Clamping used to be silent, so an operator who wrote `PORT=70000` never
    // learned the effective value differed from what they set.
    console.warn(`opencode-api: clamping ${name} to the documented range [${min}, ${max}]`);
  }
  return Math.min(max, Math.max(min, parsed));
}

/**
 * Parse a boolean environment value.
 *
 * An unrecognised spelling warns (naming the variable, never the value) and
 * falls back, so an operator who typo'd `fals` learns the value was ignored
 * instead of believing it took effect.
 */
function envBool(name: string, fallback: boolean): boolean {
  const raw = env(name)?.toLowerCase();
  if (raw === undefined) return fallback;
  if (["1", "true", "yes", "on", "enabled"].includes(raw)) return true;
  if (["0", "false", "no", "off", "disabled"].includes(raw)) return false;
  warnInvalidEnv(name, fallback);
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

/**
 * True for one trusted-proxy entry that Fastify's `proxy-addr` can compile.
 *
 * `proxy-addr` throws on an address it cannot parse (`999.999.999.999`, a prefix
 * range past the family's width), and that exception happens inside the
 * `Fastify(...)` constructor — a raw stack trace at startup instead of the
 * documented "warn and fall back to `false`". The check therefore runs here, with
 * `node:net`'s own address parser. A zone-qualified IPv6 literal is rejected
 * because `proxy-addr` does not understand the `%zone` suffix.
 *
 * A prefix has to stay narrow as well: `/0` was already rejected, but `0.0.0.0/1`
 * and `::/1` were not, and `proxy-addr` reads those as trusting half the address
 * space — the leftmost `x-forwarded-for` entry of any peer would become the
 * client address, and both the rate-limit bucket and every access-log line would
 * be caller-controlled. The floor is a quarter of the family (`/2` IPv4, `/2`
 * IPv6), so every service range an operator really fronts (`10.0.0.0/8`,
 * `172.16.0.0/12`, `fd00::/8`, `2600:1f18::/33`) stays usable while a range that
 * stops constraining anything is refused.
 */
function isTrustedProxyEntry(entry: string): boolean {
  if (entry.includes("%")) return false;
  const parts = entry.split("/");
  const address = parts[0];
  if (address === undefined || address === "" || parts.length > 2) return false;
  const family = isIP(address);
  if (family === 0) return false;
  const prefix = parts[1];
  if (prefix === undefined) return true;
  if (!/^\d{1,3}$/.test(prefix)) return false;
  const length = Number(prefix);
  const width = family === 4 ? 32 : 128;
  if (length < 2 || length > width) return false;
  return true;
}

/**
 * Parse `OPENCODE_TRUST_PROXY` into the value Fastify takes.
 *
 * The grammar extends the boolean spellings the gateway always supported with
 * the two forms a bare `true` cannot express: a hop count and a comma-separated
 * IP/CIDR allow-list. A positive integer is always a hop count — including `1`,
 * which trusts the immediate peer only. That is narrower than `true`, but it is
 * not safe by itself: the immediate peer of a direct caller is the caller, so
 * its own `x-forwarded-for` entry becomes `request.ip` and a forged value still
 * steers the credential-less rate-limit bucket. `trustProxyWarning()` reports
 * both forms on a network-reachable bind, and the CIDR allow-list is the form
 * that only resolves an address through a declared proxy. The boolean words keep
 * their old meaning.
 *
 * The hop count is kept as a number here for `GET /admin/config`; `src/server.ts`
 * compiles it into the function form Fastify actually honours (its option parser
 * only handles boolean/string/string[]/function, so a numeric option would be
 * silently ignored and trust nothing).
 *
 * An unparseable value warns (without echoing it: an operator can paste a
 * secret into the wrong variable) and falls back to `false`, the conservative
 * choice — trusting a proxy is what lets a caller steer `request.ip`, and with
 * it the credential-less rate-limit bucket.
 */
function parseTrustProxy(): Config["trustProxy"] {
  const raw = env("OPENCODE_TRUST_PROXY")?.toLowerCase();
  if (raw === undefined) return false;
  if (["true", "yes", "on", "enabled"].includes(raw)) return true;
  if (["false", "no", "off", "disabled"].includes(raw)) return false;

  const parsed = parseStrictInt(raw);
  if (parsed !== undefined) {
    if (parsed === 0) return false;
    if (parsed > 0) return parsed;
    warnInvalidEnv("OPENCODE_TRUST_PROXY", 0);
    return false;
  }

  // Every remaining value is read as a comma-separated IP/CIDR list. A single
  // entry is the common case (one trusted proxy), so the list parse must not be
  // gated on a comma being present.
  const entries = raw
    .split(",")
    .map((part) => part.trim())
    .filter((part) => part.length > 0);
  if (entries.length > 0 && entries.every(isTrustedProxyEntry)) return Object.freeze(entries);

  warnInvalidEnv("OPENCODE_TRUST_PROXY", 0);
  return false;
}

/**
 * The pino levels `OPENCODE_LOG_LEVEL` accepts.
 *
 * `src/logger.ts` hands the value straight to pino, which throws on anything
 * outside this set — an internals stack trace instead of a configuration
 * message. Validating here keeps the failure a warning and a fallback.
 *
 * `silent` is included because pino supports it (`pino.levels.values.silent`)
 * and `scripts/smoke-dist.mjs` uses it to keep the smoke output readable; the
 * closed set must not be narrower than what the logger can actually take.
 */
const LOG_LEVELS: readonly string[] = ["trace", "debug", "info", "warn", "error", "fatal", "silent"];

function envLogLevel(name: string, fallback: string): string {
  const raw = env(name);
  if (raw === undefined) return fallback;
  const normalised = raw.toLowerCase();
  if (LOG_LEVELS.includes(normalised)) return normalised;
  warnInvalidEnv(name, fallback);
  return fallback;
}

/**
 * Parse a closed-set environment value.
 *
 * A typo in an enum used to fold silently into the fallback —
 * `OPENCODE_REASONING_FIELD=boht` produced `reasoning_content` with nothing in
 * the log — so the operator could not tell the setting had been ignored.
 * Matching is case-insensitive, like `envLogLevel()`, and an unrecognised value
 * warns through `warnInvalidEnv()` (the variable name, never the value) before
 * the fallback is returned.
 */
function envEnum<T extends string>(name: string, allowed: readonly T[], fallback: T): T {
  const raw = env(name);
  if (raw === undefined) return fallback;
  const normalised = raw.toLowerCase();
  const match = allowed.find((value) => value.toLowerCase() === normalised);
  if (match !== undefined) return match;
  warnInvalidEnv(name, fallback);
  return fallback;
}

/**
 * Validate `OPENCODE_SERVER_URL`.
 *
 * A URL carrying `user:password@` is rejected outright. It cannot work: the
 * upstream client builds its requests with `new URL(...)` and `fetch()`, and
 * Node refuses a request whose URL still carries credentials, so every
 * completion would answer `503` while the password travels into the
 * caller-visible failure message and into `GET /admin/config` and
 * `GET /admin/status` (both reachable by any accepted key unless
 * `OPENCODE_ADMIN_API_KEYS` is configured). Failing at startup names the
 * variable and never echoes the value.
 */
function parseUpstreamUrl(): string | undefined {
  const raw = envOptStr("OPENCODE_SERVER_URL");
  if (raw === undefined) return undefined;

  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    // Never forward a malformed value: it may carry credentials in userinfo,
    // and downstream errors/logs would otherwise echo it verbatim.
    throw new Error("OPENCODE_SERVER_URL is not a valid URL. Set a credential-free http(s) URL.");
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error("OPENCODE_SERVER_URL must use the http:// or https:// scheme.");
  }
  if (parsed.username !== "" || parsed.password !== "") {
    throw new Error(
      "OPENCODE_SERVER_URL must not embed credentials: Node refuses a request whose URL carries userinfo, " +
        "so the upstream could never be reached. Set OPENCODE_SERVER_PASSWORD instead.",
    );
  }
  // The upstream client builds every target as `base + path`, so a query or
  // fragment would be glued into the middle of the request URL — and `/ready`
  // echoes the configured URL publicly, where a query token would leak. The
  // empty `?`/`#` forms parse to an empty `search`/`hash`, so the raw spelling is
  // checked too. No message echoes the value.
  if (parsed.search !== "" || parsed.hash !== "" || raw.includes("?") || raw.includes("#")) {
    throw new Error("OPENCODE_SERVER_URL must not include a query string or fragment.");
  }
  if (parsed.pathname !== "/") {
    throw new Error(
      "OPENCODE_SERVER_URL must point at the server root: a non-root path is not joined by the upstream client.",
    );
  }
  // A single trailing slash is the root path; drop it so `base + path` never
  // produces a doubled separator.
  return raw.replace(/\/+$/, "");
}

/** Resolve a possibly-relative path against the current working directory. */
function resolvePath(value: string): string {
  const expanded = value.startsWith("~") ? path.join(os.homedir(), value.slice(1)) : value;
  return path.resolve(expanded);
}

/** Resolve an optional filesystem path, leaving an unset value undefined. */
function resolveOptionalPath(value: string | undefined): string | undefined {
  return value === undefined ? undefined : resolvePath(value);
}

/**
 * The effects a permission rule may carry.
 *
 * Kept as a closed set because these rules gate the agent's own tools; an
 * unrecognised spelling is a startup error rather than a value forwarded
 * upstream.
 */
const PERMISSION_EFFECTS: readonly string[] = ["allow", "ask", "deny"];

/**
 * Parse the agent permission ruleset.
 *
 * Only "unset" yields `undefined`: a set variable whose JSON is not an array of
 * rule objects used to be ignored, which silently dropped an intended `deny`
 * rule. It is now a startup error. A rule without an explicit `effect` defaults
 * to `ask`, never `allow`.
 *
 * `effect` is restricted to `allow | ask | deny` (case-insensitive, normalised
 * to lower case) and anything else is a startup error naming the rule index.
 * These rules are what keep a bridged session from reaching the agent's own
 * bash/web tools, so a typo must not depend on upstream tolerance: the wrong
 * value would otherwise be forwarded verbatim to `POST /api/session`.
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
    if (!isRecord(entry)) {
      throw new Error(`OPENCODE_AGENT_PERMISSIONS[${index}] must be an object with action, resource and effect.`);
    }
    for (const key of ["action", "resource", "effect"] as const) {
      const value = entry[key];
      if (value !== undefined && typeof value !== "string") {
        throw new Error(`OPENCODE_AGENT_PERMISSIONS[${index}].${key} must be a string.`);
      }
    }
    const effect = entry["effect"];
    const normalisedEffect = typeof effect === "string" ? effect.toLowerCase() : "ask";
    if (!PERMISSION_EFFECTS.includes(normalisedEffect)) {
      throw new Error(
        `OPENCODE_AGENT_PERMISSIONS[${index}].effect must be one of ${PERMISSION_EFFECTS.join(", ")}.`,
      );
    }
    return {
      action: typeof entry["action"] === "string" ? entry["action"] : "*",
      resource: typeof entry["resource"] === "string" ? entry["resource"] : "*",
      effect: normalisedEffect,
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
  if (!isRecord(parsed)) {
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

/** Maximum fallback attempts after the primary model for one request. */
export const MAX_MODEL_FALLBACKS = 8;

/** Parse `OPENCODE_MODEL_FALLBACKS`: a JSON object of `model -> [fallback, ...]`. */
function parseFallbacks(): Record<string, readonly string[]> | undefined {
  const raw = env("OPENCODE_MODEL_FALLBACKS");
  if (raw === undefined) return undefined;

  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error('OPENCODE_MODEL_FALLBACKS must be valid JSON: an object of { "model": ["fallback", ...] }.');
  }
  if (!isRecord(parsed)) {
    throw new Error('OPENCODE_MODEL_FALLBACKS must be a JSON object of { "model": ["fallback", ...] }.');
  }
  const entries: Array<readonly [string, readonly string[]]> = [];
  for (const [key, value] of Object.entries(parsed)) {
    if (!Array.isArray(value) || value.some((entry) => typeof entry !== "string" || entry.trim() === "")) {
      throw new Error(`OPENCODE_MODEL_FALLBACKS["${key}"] must be an array of non-empty model references.`);
    }
    if (value.length > MAX_MODEL_FALLBACKS) {
      throw new Error(`OPENCODE_MODEL_FALLBACKS["${key}"] may list at most ${MAX_MODEL_FALLBACKS} fallbacks.`);
    }
    entries.push([key, value.map((entry) => (entry as string).trim())]);
  }
  return Object.fromEntries(entries);
}

/** Fields a `KeyPolicy` object may contain. */
const KEY_POLICY_FIELDS: ReadonlySet<string> = new Set([
  "rpm",
  "burst",
  "models",
  "maxConcurrent",
  "tokenBudget",
  "costBudget",
]);

/**
 * Normalise one `OPENCODE_KEY_POLICIES` target.
 *
 * A literal configured key is hashed immediately; a `key:<16 hex>` value (or a
 * bare 16-hex fingerprint, which is the form `/admin/usage` shows without its
 * prefix) is accepted as the caller identity. No other spelling can silently
 * attach a policy to an unrelated credential.
 */
function normalisePolicyTarget(target: string, apiKeys: readonly string[], index: number): string {
  if (apiKeys.includes(target)) return `key:${credentialFingerprint(target)}`;
  const match = /^(?:key:)?([0-9a-fA-F]{16})$/.exec(target);
  if (match?.[1] !== undefined) return `key:${match[1].toLowerCase()}`;
  throw new Error(
    `OPENCODE_KEY_POLICIES entry ${index} must name a configured API key or a "key:<16 hex>" fingerprint.`,
  );
}

/**
 * Parse `OPENCODE_KEY_POLICIES`.
 *
 * Valid JSON of the wrong shape is a startup error, like the alias and
 * fallback maps: silently ignoring it would leave an operator believing a
 * per-key limit is in force while every caller keeps the global one. Error
 * messages name the entry index and field, never the credential value.
 */
function parseKeyPolicies(apiKeys: readonly string[]): Readonly<Record<string, KeyPolicy>> | undefined {
  const raw = env("OPENCODE_KEY_POLICIES");
  if (raw === undefined) return undefined;

  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error(
      'OPENCODE_KEY_POLICIES must be valid JSON: an object of { "key:<16 hex>": { rpm?, burst?, models?, maxConcurrent?, tokenBudget?, costBudget? } }.',
    );
  }
  if (!isRecord(parsed)) {
    throw new Error(
      'OPENCODE_KEY_POLICIES must be a JSON object of { "key:<16 hex>": { rpm?, burst?, models?, maxConcurrent?, tokenBudget?, costBudget? } }.',
    );
  }

  const entries: Array<readonly [string, KeyPolicy]> = [];
  const seen = new Set<string>();
  const integer = (
    entry: Record<string, unknown>,
    index: number,
    field: string,
    min: number,
    max: number,
  ): number | undefined => {
    const value = entry[field];
    if (value === undefined) return undefined;
    if (typeof value !== "number" || !Number.isSafeInteger(value) || value < min || value > max) {
      throw new Error(`OPENCODE_KEY_POLICIES entry ${index}.${field} must be an integer from ${min} to ${max}.`);
    }
    return value;
  };

  for (const [target, value] of Object.entries(parsed)) {
    const index = entries.length;
    const fingerprint = normalisePolicyTarget(target, apiKeys, index);
    if (seen.has(fingerprint)) {
      throw new Error(`OPENCODE_KEY_POLICIES has more than one policy for the same caller (entry ${index}).`);
    }
    seen.add(fingerprint);
    if (!isRecord(value)) {
      throw new Error(`OPENCODE_KEY_POLICIES entry ${index} must be an object of policy fields.`);
    }
    for (const field of Object.keys(value)) {
      if (!KEY_POLICY_FIELDS.has(field)) {
        throw new Error(
          `OPENCODE_KEY_POLICIES entry ${index} has an unknown field; allowed fields are ${[...KEY_POLICY_FIELDS].join(", ")}.`,
        );
      }
    }

    const rpm = integer(value, index, "rpm", 0, MAX_RATE_LIMIT_RPM);
    const burst = integer(value, index, "burst", 0, MAX_RATE_LIMIT_RPM);
    const maxConcurrent = integer(value, index, "maxConcurrent", 1, 100_000);
    const tokenBudget = integer(value, index, "tokenBudget", 0, Number.MAX_SAFE_INTEGER);
    let costBudget: number | undefined;
    if (value["costBudget"] !== undefined) {
      const candidate = value["costBudget"];
      if (
        typeof candidate !== "number" ||
        !Number.isFinite(candidate) ||
        candidate < 0 ||
        candidate > Number.MAX_SAFE_INTEGER
      ) {
        throw new Error(
          `OPENCODE_KEY_POLICIES entry ${index}.costBudget must be a finite non-negative number.`,
        );
      }
      costBudget = candidate;
    }

    let models: readonly string[] | undefined;
    if (value["models"] !== undefined) {
      const candidate = value["models"];
      if (!Array.isArray(candidate) || candidate.some((model) => typeof model !== "string" || model.trim() === "")) {
        throw new Error(`OPENCODE_KEY_POLICIES entry ${index}.models must be an array of non-empty model references.`);
      }
      if (candidate.length > 1_000) {
        throw new Error(`OPENCODE_KEY_POLICIES entry ${index}.models may list at most 1000 entries.`);
      }
      models = Object.freeze(candidate.map((model) => (model as string).trim()));
    }

    entries.push([
      fingerprint,
      Object.freeze({
        ...(rpm === undefined ? {} : { rpm }),
        ...(burst === undefined ? {} : { burst }),
        ...(models === undefined ? {} : { models }),
        ...(maxConcurrent === undefined ? {} : { maxConcurrent }),
        ...(tokenBudget === undefined ? {} : { tokenBudget }),
        ...(costBudget === undefined ? {} : { costBudget }),
      }),
    ]);
  }

  // `Object.fromEntries` defines own properties, so a `__proto__` target can
  // never mutate the returned map's prototype even if it reached this point.
  return Object.freeze(Object.fromEntries(entries));
}

/**
 * The closed sets the reasoning environment variables accept.
 *
 * Kept next to `LOG_LEVELS` because all three are validated before `Config`
 * takes their value; anything outside the set warns and falls back.
 */
const REASONING_DEFAULTS: readonly Config["reasoningDefault"][] = ["off", "on-request", "always"];
const REASONING_FIELDS: readonly Config["reasoningField"][] = ["reasoning_content", "both"];

/**
 * Ceiling for `OPENCODE_RATE_LIMIT_RPM` / `_BURST`.
 *
 * Without a ceiling a value above `Number.MAX_SAFE_INTEGER` fell back to the
 * `0` default, which disables the limiter: the operator asking for the strictest
 * possible limit got none at all.
 */
const MAX_RATE_LIMIT_RPM = 1_000_000;

/**
 * Bounds for the two SSE tuning variables.
 *
 * `OPENCODE_SSE_HEARTBEAT_MS` documents `0` as "heartbeats disabled", so it
 * cannot use `envInt`'s plain `[min, max]` range: the zero is handled first and
 * every other value is clamped into `[1000, 600000]`, because a sub-second
 * interval would write comment frames in a tight loop. The ceiling is the same
 * one `OPENCODE_DRAIN_MS` uses — both bound how long a stalled connection may
 * hold a handler.
 */
const MIN_SSE_HEARTBEAT_MS = 1_000;
const MAX_SSE_TIMER_MS = 600_000;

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

  // A dedicated operator credential is opt-in and separate from `apiKeys`:
  // when it is empty every general key still reaches `/admin/*`.
  const adminApiKeys = envList("OPENCODE_ADMIN_API_KEYS");
  if (env("OPENCODE_ADMIN_API_KEYS") !== undefined && adminApiKeys.length === 0) {
    throw new Error(
      "OPENCODE_ADMIN_API_KEYS is set but contains no usable key. " +
        "Provide at least one non-empty key, or unset the variable to keep accepting general API keys on /admin/*.",
    );
  }

  const config: Config = {
    host: envStr("HOST", "127.0.0.1"),
    port: envInt("PORT", 20123, 1, 65_535),
    bodyLimitBytes: envInt("OPENCODE_MAX_BODY_BYTES", 64 * 1024 * 1024, 1024, 1024 * 1024 * 1024),
    // Bounds receiving the body itself, which the preHandler socket timeout
    // cannot: that timer only starts once the body has been parsed. 5 minutes
    // is generous for a 64 MiB upload and short enough to bound a slow drip.
    bodyTimeoutMs: envInt("OPENCODE_BODY_TIMEOUT_MS", 300_000, 1000, MAX_TIMER_MS),
    maxUpstreamResponseBytes: envInt(
      "OPENCODE_MAX_UPSTREAM_RESPONSE_BYTES",
      16 * 1024 * 1024,
      1024,
      256 * 1024 * 1024,
    ),
    drainMs: envInt("OPENCODE_DRAIN_MS", DEFAULT_DRAIN_MS, 0, 600_000),
    // `0` is a documented value (heartbeats disabled) that the plain range clamp
    // cannot express, so it is resolved first; every other value lands in
    // [1000, 600000]. The default mirrors `SseWriter`'s own 15 s.
    sseHeartbeatMs: (() => {
      if (parseStrictInt(env("OPENCODE_SSE_HEARTBEAT_MS") ?? "") === 0) return 0;
      return envInt("OPENCODE_SSE_HEARTBEAT_MS", 15_000, MIN_SSE_HEARTBEAT_MS, MAX_SSE_TIMER_MS);
    })(),
    sseDrainTimeoutMs: envInt("OPENCODE_SSE_DRAIN_TIMEOUT_MS", DEFAULT_DRAIN_TIMEOUT_MS, 0, MAX_SSE_TIMER_MS),
    trustProxy: parseTrustProxy(),

    apiKeys: Object.freeze(apiKeys),
    adminApiKeys: Object.freeze(adminApiKeys),
    usingDefaultApiKey,
    allowNoAuth: envBool("OPENCODE_ALLOW_NO_AUTH", false),
    metricsPublic: envBool("OPENCODE_METRICS_PUBLIC", false),
    metricsToken: envOptStr("OPENCODE_METRICS_TOKEN"),
    // The fallback here is not the `0` default on purpose. `0` means "limiter
    // disabled", so a typo (`60rpm`, `1o0`) used to warn and then silently switch
    // a security control *off* — the opposite of what the operator asked for. An
    // unparsable value falls back to a working limit instead, which is visible
    // (requests start being rejected) and fixable.
    rateLimitRpm: envInt("OPENCODE_RATE_LIMIT_RPM", 0, 0, MAX_RATE_LIMIT_RPM, 60),
    // Burst `0` derives `max(1, ceil(rpm / 6))` from the effective rpm, so it is a
    // meaningful fallback and needs no override.
    rateLimitBurst: envInt("OPENCODE_RATE_LIMIT_BURST", 0, 0, MAX_RATE_LIMIT_RPM),
    metricsRateLimitRpm: envInt("OPENCODE_METRICS_RATE_LIMIT_RPM", 0, 0, MAX_RATE_LIMIT_RPM),
    keyPolicies: parseKeyPolicies(apiKeys),
    corsOrigins: Object.freeze(envList("OPENCODE_CORS_ORIGINS")),

    upstreamUrl: parseUpstreamUrl(),
    upstreamPassword: envOptStr("OPENCODE_SERVER_PASSWORD"),
    upstreamAutostart: envBool("OPENCODE_AUTOSTART", true),
    upstreamBin: envOptStr("OPENCODE_BIN"),
    upstreamHost: envStr("OPENCODE_INTERNAL_HOST", "127.0.0.1"),
    upstreamPort: envInt("OPENCODE_INTERNAL_PORT", 20124, 1, 65_535),
    upstreamExtraArgs: Object.freeze(envList("OPENCODE_SERVER_ARGS")),
    upstreamStartTimeoutMs: envInt("OPENCODE_START_TIMEOUT_MS", 30_000, 1000, MAX_TIMER_MS),
    upstreamRequestTimeoutMs: envInt("OPENCODE_REQUEST_TIMEOUT_MS", 600_000, 1000, MAX_TIMER_MS),
    upstreamFirstTokenTimeoutMs: envInt("OPENCODE_FIRST_TOKEN_TIMEOUT_MS", 180_000, 1000, MAX_TIMER_MS),
    eventGraceMs: envInt("OPENCODE_EVENT_GRACE_MS", 5_000, 0, MAX_TIMER_MS),
    queueMaxEvents: envInt("OPENCODE_QUEUE_MAX_EVENTS", 10_000, 1, Number.MAX_SAFE_INTEGER),
    maxThinkingBudgetTokens: envInt("OPENCODE_MAX_THINKING_BUDGET_TOKENS", 0, 0, 1_000_000_000),
    upstreamLogMaxBytes: envInt("OPENCODE_UPSTREAM_LOG_MAX_BYTES", 32 * 1024 * 1024, 0, Number.MAX_SAFE_INTEGER),
    upstreamRestartCooldownMs: envInt("OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS", 5_000, 0, 3_600_000),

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
    usageLedgerPath: resolveOptionalPath(envOptStr("OPENCODE_USAGE_LEDGER_PATH")),
    idempotencyPath: resolveOptionalPath(envOptStr("OPENCODE_IDEMPOTENCY_PATH")),
    sessionCacheEnabled: envBool("OPENCODE_SESSION_CACHE", true),
    sessionTtlMs: envInt("OPENCODE_SESSION_TTL_MS", 30 * 60_000, 1000, MAX_TIMER_MS),
    sessionMaxEntries: envInt("OPENCODE_SESSION_MAX", 500, 1, Number.MAX_SAFE_INTEGER),
    sessionPersist: envBool("OPENCODE_SESSION_PERSIST", false),

    modelCacheTtlMs: envInt("OPENCODE_MODEL_CACHE_TTL_MS", 300_000, 1000, MAX_TIMER_MS),
    modelAliases: parseAliases(),
    modelFallbacks: parseFallbacks(),
    allowedModels: Object.freeze(envList("OPENCODE_ALLOWED_MODELS")),

    allowLocalFiles: envBool("OPENCODE_ALLOW_LOCAL_FILES", false),
    allowedFileRoots: Object.freeze(allowedRoots),
    allowRemoteMediaUrls: envBool("OPENCODE_ALLOW_REMOTE_MEDIA_URLS", true),
    // Off by default: enabling it lets any authenticated caller make the gateway
    // fetch loopback, private-range and cloud-metadata addresses (SSRF). Set
    // OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=true only when every URL source is trusted.
    allowPrivateMediaUrls: envBool("OPENCODE_ALLOW_PRIVATE_MEDIA_URLS", false),
    maxAttachmentBytes: envInt("OPENCODE_MAX_ATTACHMENT_BYTES", 20 * 1024 * 1024, 1, 512 * 1024 * 1024),
    maxAttachments: envInt("OPENCODE_MAX_ATTACHMENTS", 16, 1, 1_000),
    mediaFetchTimeoutMs: envInt("OPENCODE_MEDIA_FETCH_TIMEOUT_MS", 15_000, 100, MAX_TIMER_MS),

    reasoningDefault: ((): Config["reasoningDefault"] =>
      envEnum("OPENCODE_REASONING_DEFAULT", REASONING_DEFAULTS, "on-request"))(),
    exposeNativeTools: envBool("OPENCODE_EXPOSE_NATIVE_TOOLS", false),
    toolBridgeDenyNativeTools: envBool("OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS", true),
    nativeToolEventName: envStr("OPENCODE_NATIVE_TOOL_EVENT", "opencode.tool_call"),
    reasoningField: ((): Config["reasoningField"] =>
      envEnum("OPENCODE_REASONING_FIELD", REASONING_FIELDS, "reasoning_content"))(),

    logLevel: envLogLevel("OPENCODE_LOG_LEVEL", "info"),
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
