/**
 * Container readiness probe for the baked HEALTHCHECK and docker-compose.yml.
 *
 * `PORT` must be interpreted exactly as `src/config.ts` does through `envInt`:
 * trim surrounding whitespace, ignore an empty value, require a strict decimal
 * integer (a value such as `9000.5` or `abc` falls back to 20123), clamp finite
 * out-of-range values to [1, 65535], and fall back when the number is not
 * finite. Interpolating the raw value made a container listening on the
 * fallback or clamped port probe a host that never existed.
 */
import path from "node:path";
import { pathToFileURL } from "node:url";

export const DEFAULT_PORT = 20123;
export const MIN_PORT = 1;
export const MAX_PORT = 65_535;

/** Effective port the gateway listens on for a raw `PORT` environment value. */
export function normalizePort(raw) {
  const trimmed = typeof raw === "string" ? raw.trim() : "";
  if (trimmed === "" || !/^-?\d+$/.test(trimmed)) return DEFAULT_PORT;
  const parsed = Number(trimmed);
  if (!Number.isFinite(parsed)) return DEFAULT_PORT;
  return Math.min(MAX_PORT, Math.max(MIN_PORT, parsed));
}

const invokedPath = process.argv[1];
if (invokedPath !== undefined && import.meta.url === pathToFileURL(path.resolve(invokedPath)).href) {
  const port = normalizePort(process.env.PORT);
  fetch(`http://127.0.0.1:${port}/ready`)
    .then((response) => process.exit(response.ok ? 0 : 1))
    .catch(() => process.exit(1));
}
