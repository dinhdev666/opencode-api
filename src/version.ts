/**
 * Version reported by `/health` and the OpenAPI-ish discovery endpoints.
 *
 * Kept in step with `package.json` by `test/ci-guards.test.ts` and by the
 * `Check the tag against the gateway version constant` step of
 * `.github/workflows/publish.yml`. It is a compiled-in constant rather than an
 * import of the manifest because `dist/` ships without `package.json` next to
 * it, so a mismatch is a release defect: the image would answer the previous
 * version on `/health` while the tag named the new one.
 */
export const VERSION = "1.0.0";
export const SERVICE_NAME = "opencode-api";
