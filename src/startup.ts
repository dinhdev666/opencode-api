/**
 * Operator-facing startup notes.
 *
 * Kept free of side effects so a unit test can assert what an operator is told
 * without booting the gateway or loading `.env`.
 */
import { BlockList, isIP } from "node:net";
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

/** The only host *name* that is loopback; every other accepted form is a literal. */
const LOOPBACK_HOSTNAME = "localhost";

/**
 * The loopback address space, checked with `node:net`'s `BlockList` so every
 * valid spelling of the same address classifies identically.
 *
 * A string set used to be enough for `127.0.0.1`/`::1` plus one IPv4-mapped
 * form, so the RFC 5952 expanded literal `0:0:0:0:0:0:0:1` and the mapped
 * hexadecimal form `::ffff:7f00:1` were reported as network-reachable: the
 * fail-closed guard refused a loopback bind, and the SSRF/metrics warnings
 * fired on an interface no other machine can reach.
 *
 * `127.0.0.0/8` covers the whole IPv4 loopback block; `::1` the IPv6 one; and
 * `::ffff:127.0.0.0/104` the IPv4-mapped range. `BlockList` compares parsed
 * addresses, never strings, and every form outside these ranges stays
 * non-loopback (fail-closed).
 */
const LOOPBACK_ADDRESSES = new BlockList();
LOOPBACK_ADDRESSES.addSubnet("127.0.0.0", 8, "ipv4");
LOOPBACK_ADDRESSES.addAddress("::1", "ipv6");
LOOPBACK_ADDRESSES.addSubnet("::ffff:127.0.0.0", 104, "ipv6");

/** True when `host` binds the loopback interface only. */
export function isLoopbackHost(host: string): boolean {
  // A bracketed IPv6 literal (`[::1]`) is the URL form; the brackets are not
  // part of the address.
  const normalised = host.trim().toLowerCase().replace(/^\[|\]$/g, "");
  if (normalised === LOOPBACK_HOSTNAME) return true;
  const family = isIP(normalised);
  if (family === 4) return LOOPBACK_ADDRESSES.check(normalised, "ipv4");
  if (family === 6) return LOOPBACK_ADDRESSES.check(normalised, "ipv6");
  // A malformed literal (`127.1`, a DNS name) is not loopback by accident.
  return false;
}

/**
 * Advisory note for a network-reachable bind that still accepts the published
 * default API key.
 *
 * `.env.example` contains `OPENCODE_API_KEYS=sk-dummy-123` and the container
 * image hard-codes `HOST=0.0.0.0`, so the documented
 * `cp .env.example .env && docker compose up` serves a reachable gateway whose
 * only credential is printed in the repository. Whether that is acceptable is
 * the operator's decision: the exposure is reported loudly — `src/index.ts`
 * logs it at `error` level and writes it to stderr — but it is **never fatal**,
 * so a container started without any environment comes up on the default key
 * instead of crash-looping.
 *
 * `undefined` means "nothing to report": the bind host is loopback, a real key
 * is configured, or authentication is disabled on purpose with
 * `OPENCODE_ALLOW_NO_AUTH=true` (which needs no key at all).
 *
 * The published key is reported on **every** credential tier, not only
 * `OPENCODE_API_KEYS`: `OPENCODE_ADMIN_API_KEYS` and `OPENCODE_METRICS_TOKEN` are
 * accepted credentials too, so a deployment whose only `sk-dummy-123` was the
 * admin key would otherwise leave `/admin/*` open to anyone who read the
 * repository.
 */
export function defaultKeyExposureWarning(config: {
  host: string;
  usingDefaultApiKey: boolean;
  allowNoAuth: boolean;
  adminApiKeys?: readonly string[];
  metricsToken?: string;
}): string | undefined {
  const exposedTier =
    (config.usingDefaultApiKey ? "OPENCODE_API_KEYS" : undefined) ??
    (config.adminApiKeys?.includes(DEFAULT_API_KEY) === true ? "OPENCODE_ADMIN_API_KEYS" : undefined) ??
    (config.metricsToken === DEFAULT_API_KEY ? "OPENCODE_METRICS_TOKEN" : undefined);
  if (exposedTier === undefined || config.allowNoAuth) return undefined;
  if (isLoopbackHost(config.host)) return undefined;
  return (
    `WARNING: HOST=${config.host} is reachable from the network and the gateway accepts the built-in default API key ` +
    `"${DEFAULT_API_KEY}", which is published with the project (configured through ${exposedTier}).\n` +
    "Anyone who can reach that port can use every model and drive the OpenCode agent inside OPENCODE_WORKDIR.\n" +
    "The gateway starts anyway. Set OPENCODE_API_KEYS to a secret value (see .env.example) to close the surface, " +
    "bind HOST=127.0.0.1 and put a proxy in front of it, or set OPENCODE_ALLOW_NO_AUTH=true to state that " +
    "authentication is off on purpose."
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

/**
 * Warning printed when `OPENCODE_TRUST_PROXY` lets a caller pick `request.ip` on
 * a host reachable from the network.
 *
 * `true` trusts every hop and a positive hop count trusts the immediate peer, so
 * a caller that connects directly can prepend its own `x-forwarded-for` entry
 * and have it resolved as the client address. That address is the identity the
 * anonymous (`OPENCODE_ALLOW_NO_AUTH=true`) and failed-authentication rate-limit
 * buckets use, so a rotating header mints a fresh bucket per request and both
 * limiters stop applying. The gateway does not refuse to start — a hop count can
 * be correct behind a proxy that overwrites the header — but the operator is told
 * that the supported form is the IP/CIDR allow-list, which resolves an address
 * only through a declared proxy.
 *
 * A CIDR list, `false`, `0` and a loopback bind are silent.
 */
export function trustProxyWarning(config: {
  host: string;
  trustProxy: boolean | number | readonly string[];
}): string | undefined {
  if (isLoopbackHost(config.host)) return undefined;
  const trustsHops = config.trustProxy === true || (typeof config.trustProxy === "number" && config.trustProxy > 0);
  if (!trustsHops) return undefined;
  const form = config.trustProxy === true ? "true (every hop)" : `a hop count of ${config.trustProxy}`;
  return (
    `OPENCODE_TRUST_PROXY is ${form} while HOST=${config.host}, which is reachable from the network.\n` +
    "A caller that connects directly can prepend its own x-forwarded-for entry, which then becomes request.ip — " +
    "the identity the anonymous and failed-auth rate-limit buckets use.\n" +
    "Set OPENCODE_TRUST_PROXY to the IP/CIDR list of your proxies (for example 10.0.0.0/8) so an address is only " +
    "resolved through a declared proxy."
  );
}
