/**
 * Request-shape helpers shared by the wire-format adapters.
 */
import { isRecord } from "../../util.js";

/**
 * Drop explicit `null` values for the named optional top-level fields.
 *
 * SDKs commonly serialise an untouched optional option as `null`; the real APIs
 * accept that, while zod rejects `null` for a plain `.optional()`. Every other
 * key (including unknown ones) is passed through untouched, so nothing else
 * about validation changes. The original object is returned when there is
 * nothing to strip.
 */
export function stripNullFields(body: unknown, unsetFields: ReadonlySet<string>): unknown {
  if (!isRecord(body)) return body;
  let changed = false;
  const normalised: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(body)) {
    if (value === null && unsetFields.has(key)) {
      changed = true;
      continue;
    }
    // `normalised[key] = value` invokes the inherited `__proto__` setter when
    // JSON input carries an own `"__proto__"` key, replacing the copy's
    // prototype instead of copying the field. Define every key as an own data
    // property so the copy keeps exactly the keys the input had.
    Object.defineProperty(normalised, key, {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    });
  }
  return changed ? normalised : body;
}
