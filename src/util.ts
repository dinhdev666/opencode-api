/**
 * Small, dependency-free predicates shared across layers.
 *
 * Both helpers existed as byte-identical private copies in several modules
 * (`isRecord` in the chat adapter, the configuration loader and the upstream
 * client; `numberOrZero` in the usage helpers and the completion orchestrator),
 * so a fix to one could silently miss the others.
 */

/**
 * True for a plain JSON-style object.
 *
 * Arrays and `null` are excluded: every caller uses this to decide whether a
 * decoded value can be read field by field.
 */
export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** The value as a usable number, or `0` for anything else (including `NaN`). */
export function numberOrZero(value: unknown): number {
  return typeof value === "number" && Number.isFinite(value) ? value : 0;
}
