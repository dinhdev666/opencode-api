/**
 * Operator-facing startup notes.
 *
 * Kept free of side effects so a unit test can assert what an operator is told
 * without booting the gateway or loading `.env`.
 */
import path from "node:path";
import { DEFAULT_API_KEY } from "./config.js";

/**
 * Note printed when the gateway accepts the published development key.
 *
 * That is true both when nothing was configured (so the default was installed)
 * and when `OPENCODE_API_KEYS` lists it explicitly — which is what
 * `.env.example` ships and `pnpm setup` copies into `.env`.
 *
 * The structured log never carries the key itself (AGENTS.md forbids logging
 * credentials); this note is written to stderr instead, and it names the key
 * because it is already public knowledge.
 */
export function defaultApiKeyNote(projectRoot: string): string {
  return (
    `Using the built-in default API key "${DEFAULT_API_KEY}": it is accepted because OPENCODE_API_KEYS ` +
    "is unset or lists it explicitly.\n" +
    `That key is public knowledge (it ships with the project), so replace it in ${path.join(projectRoot, ".env")} ` +
    "before exposing this port to anything but localhost.\n" +
    "Set OPENCODE_ALLOW_NO_AUTH=true to disable authentication entirely on a trusted host."
  );
}

/** Hosts that only accept connections from the same machine. */
const LOOPBACK_HOSTS = new Set(["127.0.0.1", "::1", "localhost", "::ffff:127.0.0.1"]);

/** True when `host` binds the loopback interface only. */
export function isLoopbackHost(host: string): boolean {
  const normalised = host.trim().toLowerCase().replace(/^\[|\]$/g, "");
  if (LOOPBACK_HOSTS.has(normalised)) return true;
  // The whole 127.0.0.0/8 block is loopback, not just 127.0.0.1.
  return /^127(?:\.\d{1,3}){3}$/.test(normalised);
}

/**
 * Fatal-note text for the fail-open quickstart: `HOST=0.0.0.0` plus the API key
 * that ships with the repository.
 *
 * `.env.example` contains `OPENCODE_API_KEYS=sk-dummy-123` and the container
 * image hard-codes `HOST=0.0.0.0`, so the documented
 * `cp .env.example .env && docker compose up` used to publish a reachable
 * gateway whose only credential is printed in the repository. A warning is not
 * enough: the caller of this helper refuses to start.
 *
 * `undefined` means "start normally": the bind host is loopback, authentication
 * is disabled on purpose, or a real key is configured.
 */
export function defaultKeyExposureError(config: {
  host: string;
  usingDefaultApiKey: boolean;
  allowNoAuth: boolean;
}): string | undefined {
  if (!config.usingDefaultApiKey || config.allowNoAuth) return undefined;
  if (isLoopbackHost(config.host)) return undefined;
  return (
    `Refusing to start: HOST=${config.host} is reachable from the network and the gateway still accepts the ` +
    `built-in default API key "${DEFAULT_API_KEY}", which is published with the project.\n` +
    "Set OPENCODE_API_KEYS to a secret value (see .env.example), or bind HOST=127.0.0.1, " +
    "or set OPENCODE_ALLOW_NO_AUTH=true on a trusted host."
  );
}

/**
 * Warning printed when remote media may target private addresses on a host that
 * is reachable from the network.
 *
 * `OPENCODE_ALLOW_PRIVATE_MEDIA_URLS` defaults to `false`; an operator who
 * turned it back on for the loopback-only quickstart must be told that the
 * gateway now performs SSRF-capable fetches for every caller. The gateway does
 * not refuse to start: the documented Docker flow binds `0.0.0.0` and the
 * operator owns that decision.
 */
export function privateMediaUrlWarning(config: { host: string; allowPrivateMediaUrls: boolean }): string | undefined {
  if (!config.allowPrivateMediaUrls || isLoopbackHost(config.host)) return undefined;
  return (
    `OPENCODE_ALLOW_PRIVATE_MEDIA_URLS is enabled while HOST=${config.host}, which is reachable from the network.\n` +
    "Any authenticated caller can make the gateway fetch loopback, private-range and cloud-metadata URLs " +
    "(SSRF against the host network).\n" +
    "Set OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=false unless every media URL source is trusted."
  );
}

/**
 * Warning printed when `/metrics` is anonymous on a host reachable from the
 * network.
 *
 * `OPENCODE_METRICS_PUBLIC` is documented as safe only on a loopback bind, but —
 * unlike the private-media switch beside it — it used to be honoured silently.
 * The endpoint then publishes model names, per-route traffic, token volumes, the
 * session-cache size and the instance id to anyone who can reach the port. The
 * gateway does not refuse to start: publishing metrics is a deliberate choice,
 * and the operator is told exactly what it means. A configured
 * `OPENCODE_METRICS_TOKEN` re-authenticates the endpoint, so it silences the
 * warning.
 */
export function metricsPublicWarning(config: {
  host: string;
  metricsEnabled: boolean;
  metricsPublic: boolean;
  metricsToken?: string;
}): string | undefined {
  if (!config.metricsEnabled || !config.metricsPublic || config.metricsToken !== undefined) return undefined;
  if (isLoopbackHost(config.host)) return undefined;
  return (
    `OPENCODE_METRICS_PUBLIC is enabled while HOST=${config.host}, which is reachable from the network, and no ` +
    "OPENCODE_METRICS_TOKEN is configured.\n" +
    "Anonymous callers can read model names, route traffic and token volumes, the session-cache size and the " +
    "instance id from GET /metrics.\n" +
    "Set OPENCODE_METRICS_TOKEN (or bind HOST=127.0.0.1) unless the endpoint really is public."
  );
}
