/**
 * Media helpers shared by the surface adapters.
 */
import type { Config } from "../../config.js";
import type { AppContext } from "../../context.js";
import { ApiError } from "../../errors.js";
import {
  formatOmissionNote,
  resolveAttachments,
  type MediaBudget,
  type MediaSource,
  type OmittedAttachment,
} from "../../media/resolve.js";
import type { Attachment, InternalMessage } from "../../types/internal.js";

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

/** URI schemes are case-insensitive, so `DATA:` is an inline payload too. */
export function isDataUri(value: string): boolean {
  return /^data:/i.test(value);
}

/**
 * Build a media source from a URL-ish field.
 *
 * `resolveAttachment` keeps `dataUri` and `url` mutually exclusive and treats
 * `url` as http(s)-only, so an inline data URI must not be routed through it.
 * `extra` is merged after the URI field, matching every adapter's historical
 * source shape.
 */
export function mediaSourceFromUrl(url: string, extra: Partial<MediaSource> = {}): MediaSource {
  return isDataUri(url) ? { dataUri: url, ...extra } : { url, ...extra };
}

/** Render the `[kind]` / `[kind: hint]` marker used in prompt text. */
export function mediaMarker(kind: string, hint: string | undefined): string {
  return hint === undefined || hint.length === 0 ? `[${kind}]` : `[${kind}: ${hint}]`;
}

/** Enforce the full-resolution rule both OpenAI media surfaces share. */
export function assertImageDetailAuto(
  detail: string | undefined,
  field: "image_url.detail" | "input_image.detail",
  param: "messages" | "input",
): void {
  if (detail === undefined || detail === "auto") return;
  throw ApiError.badRequest(`\`${field}\` must be "auto": this gateway cannot downscale media.`, {
    code: "unsupported_parameter",
    param,
  });
}

/** One message whose media has been separated from its text, before resolution. */
export interface MessageMediaDraft {
  message: InternalMessage;
  sources: MediaSource[];
}

/**
 * Resolve the media of every message in one `resolveAttachments` call.
 *
 * The flat result is mapped back onto the messages it came from: attachment
 * order is the declaration order (the resolver preserves it), and an omission
 * carries its declaration index, which is remapped to the message-local index so
 * each message keeps the prompt note it had when it was resolved on its own.
 */
export async function resolveMessageMedia(
  drafts: readonly MessageMediaDraft[],
  config: Config,
  options: {
    signal: AbortSignal;
    budget: MediaBudget;
    field: string;
    /** Called for every source the budget dropped before downloading it. */
    onOmit?: (omission: OmittedAttachment) => void;
  },
): Promise<InternalMessage[]> {
  const limits = { maxCount: config.maxAttachments, maxBytes: config.maxAttachmentBytes };
  const owners: number[] = [];
  const allSources: MediaSource[] = [];
  const starts: number[] = [];
  for (const [index, draft] of drafts.entries()) {
    starts.push(allSources.length);
    // Appended one by one: `push(...array)` throws `RangeError` once the array
    // grows past the engine's argument limit (~125 000 elements), which a body
    // far below `bodyLimitBytes` can reach with minimal media parts.
    for (const source of draft.sources) {
      owners.push(index);
      allSources.push(source);
    }
  }

  const resolved =
    allSources.length > 0
      ? await resolveAttachments(allSources, config, {
          signal: options.signal,
          budget: options.budget,
          field: options.field,
          ...(options.onOmit === undefined ? {} : { onOmit: options.onOmit }),
        })
      : { attachments: [] as Attachment[], omitted: [] as OmittedAttachment[] };

  const omittedIndexes = new Set(resolved.omitted.map((entry) => entry.index));
  const attachmentsByMessage: Attachment[][] = drafts.map(() => []);
  let attachmentIndex = 0;
  for (let index = 0; index < allSources.length; index += 1) {
    if (omittedIndexes.has(index)) continue;
    const attachment = resolved.attachments[attachmentIndex];
    attachmentIndex += 1;
    if (attachment === undefined) break;
    const owner = owners[index];
    if (owner !== undefined) attachmentsByMessage[owner]?.push(attachment);
  }

  const omittedByMessage = new Map<number, OmittedAttachment[]>();
  for (const omission of resolved.omitted) {
    const owner = owners[omission.index];
    if (owner === undefined) continue;
    const local = omission.index - (starts[owner] ?? 0);
    const list = omittedByMessage.get(owner) ?? [];
    list.push({ ...omission, index: local });
    omittedByMessage.set(owner, list);
  }

  return drafts.map((draft, index) => {
    const message = draft.message;
    const note = formatOmissionNote(omittedByMessage.get(index) ?? [], limits);
    const text = [message.text, note].filter((part) => part.length > 0).join("\n");
    if (text.length > 0) message.text = text;
    const attachments = attachmentsByMessage[index] ?? [];
    if (attachments.length > 0) message.attachments = attachments;
    return message;
  });
}
