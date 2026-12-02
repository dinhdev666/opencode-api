/**
 * Media resolution.
 *
 * Clients can reference media four ways: a `data:` URI, a bare base64 payload, a
 * remote `http(s)` URL, or (when explicitly enabled) a server-side file path.
 * Everything is normalised into an in-memory `Attachment` carrying base64 bytes,
 * a MIME type and an inferred category.
 *
 * OpenCode's prompt API only accepts `data:` and `file://` URIs, so remote media
 * and local files are always inlined here rather than forwarded by reference.
 *
 * All reads are bounded by `config.maxAttachmentBytes`, and remote fetches are
 * streamed with a hard cap so a hostile or accidental large response cannot
 * exhaust memory.
 */
import type { LookupAddress } from "node:dns";
import dns from "node:dns/promises";
import fsp from "node:fs/promises";
import http from "node:http";
import https from "node:https";
import net from "node:net";
import path from "node:path";
import type { Config } from "../config.js";
import { ApiError } from "../errors.js";
import type { Attachment } from "../types/internal.js";
import { kindFromMime, mimeFromFileName, normalise, sniffMime } from "./mime.js";

export interface MediaSource {
  /** Full `data:<mime>;base64,<payload>` URI. */
  dataUri?: string;
  /** Bare base64 payload (no `data:` prefix). */
  base64?: string;
  /** Declared MIME type; sniffed when absent. */
  mime?: string;
  /** Remote `http(s)` URL, fetched by the gateway. */
  url?: string;
  /** Local filesystem path; requires `OPENCODE_ALLOW_LOCAL_FILES=true`. */
  path?: string;
  /** File name hint, used for MIME inference and logging. */
  name?: string;
}

export interface ResolveOptions {
  /** Request field name reported in validation errors. */
  field?: string;
  /** Abort signal from the inbound request. */
  signal?: AbortSignal;
}

const DATA_URI_PATTERN = /^data:([^,]*?),(.*)$/s;

/** Resolve any supported media source into an attachment. */
export async function resolveAttachment(
  source: MediaSource,
  config: Config,
  options: ResolveOptions = {},
): Promise<Attachment> {
  const field = options.field ?? "attachment";
  const provided = [source.dataUri, source.base64, source.url, source.path].filter(
    (value): value is string => typeof value === "string" && value.length > 0,
  );

  if (provided.length === 0) {
    throw ApiError.badRequest("Attachment has no source: provide dataUri, base64, url or path.", {
      code: "invalid_attachment",
      param: field,
    });
  }
  if (provided.length > 1) {
    throw ApiError.badRequest("Attachment must use exactly one source (dataUri, base64, url or path).", {
      code: "invalid_attachment",
      param: field,
    });
  }

  if (source.dataUri) return resolveDataUri(source, config, field);
  if (source.base64 !== undefined) return resolveBase64(source, config, field);
  if (source.url) return resolveUrl(source, config, field, options.signal);
  return resolveLocalFile(source, config, field);
}

/** Build a `data:` URI from an attachment payload. */
export function buildDataUri(attachment: Pick<Attachment, "data" | "mime">): string {
  return `data:${attachment.mime};base64,${attachment.data}`;
}

function resolveDataUri(source: MediaSource, config: Config, field: string): Attachment {
  const match = DATA_URI_PATTERN.exec(source.dataUri ?? "");
  if (!match) {
    throw ApiError.badRequest("Malformed data URI in attachment.", { code: "invalid_attachment", param: field });
  }
  const meta = match[1] ?? "";
  const payload = match[2] ?? "";
  const isBase64 = /;base64/i.test(meta);
  const declaredMime = normalise(meta.split(";")[0] ?? "") || undefined;

  let buffer: Buffer;
  if (isBase64) {
    buffer = decodeBase64(payload, field);
  } else {
    try {
      buffer = Buffer.from(decodeURIComponent(payload), "utf8");
    } catch {
      throw ApiError.badRequest("Malformed percent-encoding in a non-base64 data URI.", {
        code: "invalid_attachment",
        param: field,
      });
    }
  }

  assertWithinBudget(buffer.byteLength, config, field, source.name);

  const mime = sniffOrDeclare(buffer, declaredMime ?? source.mime, source.name);
  return toAttachment(buffer, mime, source.name, field, "data-uri");
}

function resolveBase64(source: MediaSource, config: Config, field: string): Attachment {
  const buffer = decodeBase64(source.base64 ?? "", field);
  assertWithinBudget(buffer.byteLength, config, field, source.name);
  const mime = sniffOrDeclare(buffer, source.mime, source.name);
  return toAttachment(buffer, mime, source.name, field, "base64");
}

async function resolveUrl(
  source: MediaSource,
  config: Config,
  field: string,
  signal: AbortSignal | undefined,
): Promise<Attachment> {
  if (!config.allowRemoteMediaUrls) {
    throw ApiError.badRequest(
      "Remote media URLs are disabled on this server (OPENCODE_ALLOW_REMOTE_MEDIA_URLS=false).",
      { code: "remote_media_disabled", param: field },
    );
  }

  let current = parseHttpUrl(source.url, field);

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(new Error("media fetch timeout")), config.mediaFetchTimeoutMs);
  const onAbort = (): void => controller.abort(signal?.reason);
  // `AbortSignal.abort()` is already aborted, and an already-aborted signal never
  // fires its listeners: without this branch an aborted caller still downloaded
  // every remaining attachment.
  if (signal?.aborted) controller.abort(signal.reason);
  else signal?.addEventListener("abort", onAbort, { once: true });

  try {
    // Redirects are followed manually so every hop is re-validated: letting the
    // HTTP client follow them would let an allowed public URL bounce the request
    // to loopback or a cloud metadata endpoint.
    for (let hop = 0; hop <= MAX_REDIRECTS; hop += 1) {
      const pinned = await resolvePinnedAddress(current, config, field);
      const response = await requestMedia(current, controller.signal, pinned);

      const location = headerValue(response.headers["location"]);
      if (!isRedirect(response.status) || !location) {
        if (response.status < 200 || response.status >= 300) {
          response.body.destroy();
          throw ApiError.badRequest(`Attachment download failed with HTTP ${response.status}: ${current.toString()}`, {
            code: "attachment_download_failed",
            param: field,
          });
        }

        const declaredLength = Number(headerValue(response.headers["content-length"]) ?? "0");
        if (Number.isFinite(declaredLength) && declaredLength > config.maxAttachmentBytes) {
          response.body.destroy();
          throw ApiError.badRequest(
            `Attachment is larger than the ${config.maxAttachmentBytes}-byte limit (content-length: ${declaredLength}).`,
            { code: "attachment_too_large", param: field },
          );
        }

        const buffer = await readBounded(response.body, config.maxAttachmentBytes, field);
        const headerMime = normalise(headerValue(response.headers["content-type"]) ?? "") || undefined;
        const name = source.name ?? deriveName(current, headerMime);
        const mime = sniffOrDeclare(buffer, headerMime ?? source.mime, name);
        return toAttachment(buffer, mime, name, field, current.toString());
      }

      if (hop === MAX_REDIRECTS) {
        response.body.destroy();
        throw ApiError.badRequest(`Attachment URL exceeded ${MAX_REDIRECTS} redirects: ${source.url}`, {
          code: "attachment_download_failed",
          param: field,
        });
      }

      let next: URL;
      try {
        next = new URL(location, current);
      } catch {
        response.body.destroy();
        throw ApiError.badRequest(`Attachment redirect returned an invalid location: ${location}`, {
          code: "attachment_download_failed",
          param: field,
        });
      }
      // Scheme allow-list before the next hop; the address guard runs per hop.
      parseHttpUrl(next.toString(), field);
      response.body.destroy();
      current = next;
    }

    throw ApiError.badRequest(`Attachment URL exceeded ${MAX_REDIRECTS} redirects: ${source.url}`, {
      code: "attachment_download_failed",
      param: field,
    });
  } catch (error) {
    if (error instanceof ApiError) throw error;
    const reason = error instanceof Error ? error.message : String(error);
    throw ApiError.badRequest(`Could not download attachment from ${current.toString()}: ${reason}`, {
      code: "attachment_download_failed",
      param: field,
    });
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener("abort", onAbort);
  }
}

/** An address that passed the private-network guard and will be dialled directly. */
interface PinnedAddress {
  readonly address: string;
  /** 4 or 6. */
  readonly family: number;
}

/** First value of an HTTP header that Node may expose as an array. */
function headerValue(value: string | string[] | undefined): string | undefined {
  if (Array.isArray(value)) return value[0];
  return value;
}

/**
 * Resolve the host of a URL and return the address the connection must use.
 *
 * With `OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=true` the guard is off and `undefined`
 * is returned: the public path keeps the default connect-time resolution. With
 * the guard on, the address is pinned and handed to the request through a
 * `lookup` callback, so the socket connects to exactly the address that was
 * validated instead of resolving the hostname a second time (DNS rebinding).
 */
async function resolvePinnedAddress(url: URL, config: Config, field: string): Promise<PinnedAddress | undefined> {
  if (config.allowPrivateMediaUrls) return undefined;

  const hostname = url.hostname.replace(/^\[|\]$/g, "");
  if (isPrivateHost(hostname)) {
    throw ApiError.badRequest(
      `Refusing to fetch a private network address (${hostname}); set OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=true to allow it.`,
      { code: "private_media_blocked", param: field },
    );
  }

  const literal = net.isIP(hostname);
  if (literal !== 0) return { address: hostname, family: literal };

  const validated = await lookupAddresses(hostname);
  assertAddressesPublic(validated, hostname, field);

  // Resolve once more immediately before dialling: the first answer validated
  // above, the second is what the socket will use. Both must be public, so a
  // hostname that flips to a private address between the check and the connect
  // is rejected instead of reached.
  const pinned = await lookupAddresses(hostname);
  assertAddressesPublic(pinned, hostname, field);
  const first = pinned[0];
  if (first === undefined) {
    throw ApiError.badRequest(`Attachment host ${hostname} resolved to no addresses.`, {
      code: "attachment_download_failed",
      param: field,
    });
  }
  return { address: first.address, family: first.family };
}

async function lookupAddresses(hostname: string): Promise<LookupAddress[]> {
  return dns.lookup(hostname, { all: true, verbatim: true });
}

function assertAddressesPublic(addresses: readonly LookupAddress[], hostname: string, field: string): void {
  for (const entry of addresses) {
    if (isPrivateHost(entry.address)) {
      throw ApiError.badRequest(
        `Refusing to fetch ${hostname}: it resolves to a private address (${entry.address}).`,
        { code: "private_media_blocked", param: field },
      );
    }
  }
}

/** A `net` lookup callback that always returns the pinned address. */
function pinnedLookup(pinned: PinnedAddress): net.LookupFunction {
  return (hostname, options, callback) => {
    if (options.all === true) {
      callback(null, [{ address: pinned.address, family: pinned.family }]);
      return;
    }
    callback(null, pinned.address, pinned.family);
  };
}

interface MediaResponse {
  readonly status: number;
  readonly headers: http.IncomingHttpHeaders;
  readonly body: http.IncomingMessage;
}

/**
 * Issue one GET for a remote attachment.
 *
 * `node:http`/`node:https` are used directly instead of `fetch` because they
 * accept a `lookup` callback: that is what pins the connection to the validated
 * address. Host and (for HTTPS) SNI keep the original hostname.
 */
function requestMedia(url: URL, signal: AbortSignal, pinned: PinnedAddress | undefined): Promise<MediaResponse> {
  return new Promise((resolve, reject) => {
    const isHttps = url.protocol === "https:";
    const hostname = url.hostname.replace(/^\[|\]$/g, "");
    const options: https.RequestOptions = {
      protocol: url.protocol,
      hostname,
      port: url.port !== "" ? Number(url.port) : isHttps ? 443 : 80,
      path: `${url.pathname}${url.search}`,
      method: "GET",
      headers: {
        accept: "*/*",
        // `node:http` does not decompress bodies the way `fetch` did, so ask for
        // the bytes as they are stored.
        "accept-encoding": "identity",
        "user-agent": "opencode-api/0.1",
        // Preserve the caller-visible authority even when the socket is pinned.
        host: url.host,
      },
      signal,
      ...(pinned ? { lookup: pinnedLookup(pinned) } : {}),
    };
    // TLS SNI must stay the hostname, not the pinned address.
    if (isHttps && net.isIP(hostname) === 0) options.servername = hostname;

    const request = (isHttps ? https : http).request(options);
    request.once("error", reject);
    request.once("response", (response) => {
      resolve({ status: response.statusCode ?? 0, headers: response.headers, body: response });
    });
    request.end();
  });
}

/** Maximum number of redirect hops followed for a remote attachment. */
const MAX_REDIRECTS = 5;

function isRedirect(status: number): boolean {
  return status === 301 || status === 302 || status === 303 || status === 307 || status === 308;
}

function parseHttpUrl(value: string | undefined, field: string): URL {
  let parsed: URL;
  try {
    parsed = new URL(value ?? "");
  } catch {
    throw ApiError.badRequest(`Invalid attachment URL: ${value}`, { code: "invalid_attachment", param: field });
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw ApiError.badRequest(`Unsupported attachment URL protocol: ${parsed.protocol}`, {
      code: "invalid_attachment",
      param: field,
    });
  }
  return parsed;
}

async function resolveLocalFile(source: MediaSource, config: Config, field: string): Promise<Attachment> {
  if (!config.allowLocalFiles) {
    throw ApiError.badRequest(
      "Local file attachments are disabled on this server (OPENCODE_ALLOW_LOCAL_FILES=false).",
      { code: "local_files_disabled", param: field },
    );
  }

  const requested = source.path ?? "";
  const absolute = path.resolve(requested);

  let realPath: string;
  try {
    realPath = await fsp.realpath(absolute);
  } catch {
    throw ApiError.badRequest(`Attachment file does not exist or is not readable: ${requested}`, {
      code: "attachment_not_found",
      param: field,
    });
  }

  if (!isWithinRoots(realPath, config.allowedFileRoots)) {
    throw ApiError.badRequest(
      `Attachment path is outside the allowed roots (${config.allowedFileRoots.join(", ")}).`,
      { code: "attachment_path_forbidden", param: field },
    );
  }

  const stats = await fsp.stat(realPath);
  if (!stats.isFile()) {
    throw ApiError.badRequest(`Attachment path is not a regular file: ${requested}`, {
      code: "invalid_attachment",
      param: field,
    });
  }
  if (stats.size > config.maxAttachmentBytes) {
    throw ApiError.badRequest(
      `Attachment is larger than the ${config.maxAttachmentBytes}-byte limit (${stats.size} bytes).`,
      { code: "attachment_too_large", param: field },
    );
  }

  const buffer = await fsp.readFile(realPath);
  const name = source.name ?? path.basename(realPath);
  // The pre-read `stat` can be stale (a file that grows between the two calls)
  // or meaningless (procfs reports size 0 for a regular file), so the bytes that
  // were actually read are checked against the same budget as well.
  assertWithinBudget(buffer.byteLength, config, field, name);
  const mime = sniffOrDeclare(buffer, source.mime, name);
  return toAttachment(buffer, mime, name, field, realPath);
}

function decodeBase64(payload: string, field: string): Buffer {
  const cleaned = payload.replace(/\s+/g, "");
  if (cleaned.length === 0) {
    throw ApiError.badRequest("Attachment payload is empty.", { code: "invalid_attachment", param: field });
  }
  if (!/^[A-Za-z0-9+/_-]*={0,2}$/.test(cleaned)) {
    throw ApiError.badRequest("Attachment payload is not valid base64.", {
      code: "invalid_attachment",
      param: field,
    });
  }
  const normalised = cleaned.replace(/-/g, "+").replace(/_/g, "/");
  const buffer = Buffer.from(normalised, "base64");
  if (buffer.byteLength === 0) {
    throw ApiError.badRequest("Attachment payload decoded to zero bytes.", {
      code: "invalid_attachment",
      param: field,
    });
  }
  return buffer;
}

function sniffOrDeclare(buffer: Buffer, declaredMime: string | undefined, name: string | undefined): string {
  const fromName = name ? mimeFromFileName(name) : undefined;
  const fallback = declaredMime ? normalise(declaredMime) : fromName;
  const sniffed = sniffMime(buffer, fallback);
  // Sniffing wins for well-known binary signatures; otherwise keep the declared type.
  if (sniffed !== "application/octet-stream") return sniffed;
  return fallback ?? "application/octet-stream";
}

function toAttachment(
  buffer: Buffer,
  mime: string,
  name: string | undefined,
  field: string,
  origin: string,
): Attachment {
  if (buffer.byteLength === 0) {
    throw ApiError.badRequest("Attachment is empty.", { code: "invalid_attachment", param: field });
  }
  return {
    data: buffer.toString("base64"),
    mime,
    kind: kindFromMime(mime),
    ...(name ? { name } : {}),
    origin,
    size: buffer.byteLength,
  };
}

function assertWithinBudget(bytes: number, config: Config, field: string, name: string | undefined): void {
  if (bytes > config.maxAttachmentBytes) {
    throw ApiError.badRequest(
      `Attachment${name ? ` '${name}'` : ""} is ${bytes} bytes, above the ${config.maxAttachmentBytes}-byte limit.`,
      { code: "attachment_too_large", param: field },
    );
  }
}

async function readBounded(body: http.IncomingMessage, maxBytes: number, field: string): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let total = 0;

  for await (const chunk of body as AsyncIterable<Buffer | string | Uint8Array>) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buffer.byteLength;
    if (total > maxBytes) {
      body.destroy();
      throw ApiError.badRequest(`Attachment download exceeded the ${maxBytes}-byte limit.`, {
        code: "attachment_too_large",
        param: field,
      });
    }
    chunks.push(buffer);
  }

  return Buffer.concat(chunks, total);
}

function deriveName(url: URL, mime: string | undefined): string | undefined {
  const base = path.basename(url.pathname);
  if (base && base !== "/" && base !== ".") return base;
  if (!mime) return undefined;
  const extension = MIME_SAMPLE_EXTENSIONS[mime];
  return extension ? `attachment.${extension}` : "attachment";
}

const MIME_SAMPLE_EXTENSIONS: Record<string, string> = {
  "image/png": "png",
  "image/jpeg": "jpg",
  "image/gif": "gif",
  "image/webp": "webp",
  "application/pdf": "pdf",
  "audio/mpeg": "mp3",
  "audio/wav": "wav",
  "video/mp4": "mp4",
  "video/webm": "webm",
};

/** True when a hostname resolves to a non-public address. */
export function isPrivateHost(hostname: string): boolean {
  let host = hostname.replace(/^\[|\]$/g, "").toLowerCase();

  // IPv4-mapped IPv6, in either the dotted form (`::ffff:127.0.0.1`) or the
  // normalised hex form WHATWG URL produces (`::ffff:7f00:1`).
  const mapped = embeddedIpv4(host);
  if (mapped !== undefined) host = mapped;

  // DNS names get the name-based checks only: a hostname that merely starts
  // with `fc`, `fd` or `fe` (fcbank.com, fdic.gov, ...) is not an IPv6 range.
  if (!host.includes(":")) return isPrivateHostname(host);
  return isPrivateIpv6(host);
}

/** Convert `::ffff:a.b.c.d` / `::ffff:xxxx:yyyy` / `::xxxx:yyyy` to dotted IPv4. */
function embeddedIpv4(host: string): string | undefined {
  const mapped = /^::ffff:(.+)$/.exec(host);
  const tail = mapped?.[1] ?? /^::([0-9a-f]{1,4}:[0-9a-f]{1,4})$/.exec(host)?.[1];
  if (tail === undefined) return undefined;
  if (/^\d{1,3}(?:\.\d{1,3}){3}$/.test(tail)) return tail;
  const hex = /^([0-9a-f]{1,4}):([0-9a-f]{1,4})$/.exec(tail);
  if (!hex) return undefined;
  const high = Number.parseInt(hex[1] as string, 16);
  const low = Number.parseInt(hex[2] as string, 16);
  return `${(high >> 8) & 0xff}.${high & 0xff}.${(low >> 8) & 0xff}.${low & 0xff}`;
}

function isPrivateHostname(host: string): boolean {
  if (host === "") return false;
  if (host === "localhost" || host.endsWith(".localhost")) return true;
  if (host.endsWith(".local") || host.endsWith(".internal") || host.endsWith(".home.arpa")) return true;
  const octets = parseIpv4(host);
  return octets !== undefined && isPrivateIpv4(octets);
}

function parseIpv4(host: string): [number, number, number, number] | undefined {
  const match = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(host);
  if (!match) return undefined;
  const octets = match.slice(1, 5).map((part) => Number(part));
  if (octets.some((part) => !Number.isInteger(part) || part < 0 || part > 255)) return undefined;
  return octets as [number, number, number, number];
}

function isPrivateIpv4(octets: readonly [number, number, number, number]): boolean {
  const [a, b] = octets;
  if (a === 0 || a === 10 || a === 127) return true;
  if (a === 169 && b === 254) return true;
  if (a === 172 && b >= 16 && b <= 31) return true;
  if (a === 192 && b === 168) return true;
  if (a === 192 && b === 0) return true;
  if (a === 198 && (b === 18 || b === 19)) return true;
  if (a === 100 && b >= 64 && b <= 127) return true;
  // Multicast (224/4), reserved (240/4) and the limited broadcast address.
  if (a >= 224) return true;
  return false;
}

function isPrivateIpv6(host: string): boolean {
  if (net.isIP(host) !== 6) return false;
  if (host === "::" || host === "::1") return true;
  // Unique-local fc00::/7 and link-local fe80::/10.
  if (host.startsWith("fc") || host.startsWith("fd")) return true;
  if (/^fe[89ab]/.test(host)) return true;
  // Deprecated site-local fec0::/10 and multicast ff00::/8.
  if (/^fe[c-f]/.test(host)) return true;
  if (host.startsWith("ff")) return true;
  // Transition mechanisms that can carry another address family: NAT64
  // (64:ff9b::/96) and 6to4 (2002::/16).
  if (host.startsWith("64:ff9b:") || host.startsWith("2002:")) return true;
  return false;
}

/** True when a path is the root itself or lives below one of the roots. */
export function isWithinRoots(candidate: string, roots: readonly string[]): boolean {
  const resolved = path.resolve(candidate);
  for (const root of roots) {
    const rootPath = path.resolve(root);
    if (resolved === rootPath) return true;
    const relative = path.relative(rootPath, resolved);
    if (relative !== "" && !relative.startsWith("..") && !path.isAbsolute(relative)) return true;
  }
  return false;
}