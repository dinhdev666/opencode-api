/**
 * Media helpers shared by the surface adapters.
 */
import type { AppContext } from "../../context.js";

/**
 * Count a media block the request budget dropped before downloading it.
 *
 * Every surface resolves its media against one request budget, so the same
 * omission has to be visible in `/metrics` no matter which endpoint produced it;
 * the `onOmit` hook existed for this but nothing in `src/` passed it, so a caller's
 * attachments could be dropped with only the prompt note to show for it.
 */
export function recordAttachmentOmission(
  ctx: Pick<AppContext, "metrics">,
  omission: { reason: "count" | "bytes" },
): void {
  try {
    ctx.metrics.attachmentOmissions.inc({ reason: omission.reason });
  } catch {
    // Instrumentation must never fail the request it observes.
  }
}
