/**
 * MIME helpers shared by the media resolver and the API surfaces.
 */
import path from "node:path";
import type { AttachmentKind } from "../types/internal.js";

const MIME_BY_EXTENSION: Record<string, string> = {
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".gif": "image/gif",
  ".webp": "image/webp",
  ".bmp": "image/bmp",
  ".tif": "image/tiff",
  ".tiff": "image/tiff",
  ".avif": "image/avif",
  ".heic": "image/heic",
  ".svg": "image/svg+xml",
  ".pdf": "application/pdf",
  ".txt": "text/plain",
  ".md": "text/markdown",
  ".csv": "text/csv",
  ".json": "application/json",
  ".xml": "application/xml",
  ".yaml": "application/yaml",
  ".yml": "application/yaml",
  ".html": "text/html",
  ".htm": "text/html",
  ".mp3": "audio/mpeg",
  ".wav": "audio/wav",
  ".m4a": "audio/mp4",
  ".aac": "audio/aac",
  ".ogg": "audio/ogg",
  ".oga": "audio/ogg",
  ".opus": "audio/opus",
  ".flac": "audio/flac",
  ".weba": "audio/webm",
  ".mp4": "video/mp4",
  ".m4v": "video/mp4",
  ".mov": "video/quicktime",
  ".webm": "video/webm",
  ".mkv": "video/x-matroska",
  ".avi": "video/x-msvideo",
  ".mpeg": "video/mpeg",
  ".mpg": "video/mpeg",
};

/**
 * Look up a MIME type from a file name or extension.
 *
 * Accepts a dotted extension (`.png`), a bare one (`png`) and a file name
 * (`photo.PNG`); the bare extension form used to return `undefined` because
 * `path.extname("png")` is `""`.
 */
export function extensionToMime(extension: string): string | undefined {
  const trimmed = extension.trim();
  if (trimmed === "") return undefined;
  const normalised = trimmed.startsWith(".")
    ? trimmed
    : trimmed.includes(".")
      ? path.extname(trimmed)
      : `.${trimmed}`;
  return MIME_BY_EXTENSION[normalised.toLowerCase()];
}

/** MIME type inferred from a file name, if known. */
export function mimeFromFileName(fileName: string): string | undefined {
  return extensionToMime(path.extname(fileName));
}

export function isImage(mime: string): boolean {
  return normalise(mime).startsWith("image/");
}

export function isAudio(mime: string): boolean {
  const value = normalise(mime);
  return value.startsWith("audio/") || value === "application/ogg";
}

export function isVideo(mime: string): boolean {
  return normalise(mime).startsWith("video/");
}

export function isPdf(mime: string): boolean {
  return normalise(mime) === "application/pdf";
}

export function isTextual(mime: string): boolean {
  const value = normalise(mime);
  return value.startsWith("text/") || value === "application/json" || value === "application/xml" || value === "application/yaml";
}

/** Broad category used for capability checks and transcript rendering. */
export function kindFromMime(mime: string): AttachmentKind {
  if (isImage(mime)) return "image";
  if (isAudio(mime)) return "audio";
  if (isVideo(mime)) return "video";
  if (isPdf(mime)) return "document";
  if (isTextual(mime)) return "text";
  return "binary";
}

/** Strip parameters (`; charset=...`) and normalise case. */
export function normalise(mime: string): string {
  return (mime.split(";")[0] ?? mime).trim().toLowerCase();
}

/**
 * RFC 6838 `type/subtype` grammar for a MIME value without parameters.
 *
 * The media type reaches an upstream `data:<mime>;base64,...` URI, where a comma
 * would end the media type early and turn the rest of the header into data that
 * is no longer base64. Control characters would reach the upstream JSON and the
 * `[<kind>: <mime>]` prompt marker. Both the caller-declared value and a remote
 * `Content-Type` header are rejected here rather than embedded.
 */
const MIME_TYPE_PATTERN = /^[a-z0-9][a-z0-9!#$&^_.+-]*\/[a-z0-9][a-z0-9!#$&^_.+-]*$/;

/** True when `mime` is a parameter-free `type/subtype` value that may be embedded. */
export function isValidMimeType(mime: string): boolean {
  return MIME_TYPE_PATTERN.test(mime);
}

/**
 * Normalise a declared MIME value, or `undefined` when it would be unsafe to
 * embed.
 *
 * This is the single choke point for both the caller declaration and a remote
 * `Content-Type` header: a value that does not match the `type/subtype` grammar
 * (a comma, a control character, free-form text) must not survive into the
 * upstream `data:` URI, the transcript marker or the response body. Callers fall
 * back to sniffing, and then to `application/octet-stream`.
 */
export function normaliseMimeType(mime: string): string | undefined {
  const value = normalise(mime);
  return isValidMimeType(value) ? value : undefined;
}

/**
 * Sniff a MIME type from magic bytes.
 *
 * Falls back to `fallback` when the signature is not recognised, so callers can
 * combine it with a declared value or a file extension.
 */
export function sniffMime(buffer: Buffer, fallback?: string): string {
  const detected = detectFromMagic(buffer);
  if (detected) return detected;
  // The fallback may be a raw declaration or a header value: route it through
  // the same validator as every other MIME value so a comma or CRLF cannot end
  // up in a `data:` URI when a caller passes one straight through.
  return (fallback === undefined ? undefined : normaliseMimeType(fallback)) ?? "application/octet-stream";
}

/**
 * True when `buffer` starts with a complete, plausible GIF header.
 *
 * Guards a three-byte ASCII signature for the same reason `isPlausibleBmp()` guards
 * `BM`: a plain text file whose first letters are "GIF" used to be advertised as
 * `image/gif`, and a text-only model then answered `400 unsupported_modality` for
 * a document it could have read.
 */
function isPlausibleGif(buffer: Buffer): boolean {
  const header = buffer.subarray(0, 6).toString("latin1");
  return header === "GIF87a" || header === "GIF89a";
}

/**
 * True when `buffer` starts with a plausible ID3v2 tag.
 *
 * `ID3` + version 2–4 + a flags byte in the reserved bits' range; three ASCII
 * bytes alone are not a magic number, and "ID3 tags describe an MP3." was
 * advertised as `audio/mpeg`.
 */
function isPlausibleId3(buffer: Buffer): boolean {
  if (buffer.subarray(0, 3).toString("latin1") !== "ID3") return false;
  const majorVersion = buffer[3] ?? 0;
  const revision = buffer[4] ?? 0;
  const flags = buffer[5] ?? 0;
  return majorVersion >= 2 && majorVersion <= 4 && revision <= 0xff && (flags & 0xf0) === 0;
}

/**
 * True when `buffer` starts with a BMP header the image decoders would accept.
 *
 * Guards the two-byte `BM` signature: a text payload that merely starts with
 * those letters used to be advertised as `image/bmp`, so a text-only model
 * answered `400 unsupported_modality` for a plain document.
 */
function isPlausibleBmp(buffer: Buffer): boolean {
  if (buffer.length < 14) return false;
  const fileSize = buffer.readUInt32LE(2);
  if (fileSize !== 0 && fileSize !== 0xffffffff && fileSize > buffer.length) return false;
  if (buffer.readUInt32LE(6) !== 0) return false;
  const pixelOffset = buffer.readUInt32LE(10);
  return pixelOffset >= 14 && pixelOffset <= buffer.length;
}

/**
 * ISO-BMFF brands that denote a HEIF still image.
 *
 * `heic`/`heix` are the original HEVC-coded still brands, `hevc`/`hevx` the
 * scalable variants, `heim`/`heis` the multiview ones, `mif1` the generic HEIF
 * container and `msf1` the HEIF image sequence.
 */
const HEIF_IMAGE_BRANDS: ReadonlySet<string> = new Set([
  "heic",
  "heix",
  "hevc",
  "hevx",
  "heim",
  "heis",
  "mif1",
  "msf1",
]);

function detectFromMagic(buffer: Buffer): string | undefined {
  if (buffer.length < 4) return undefined;

  const startsWith = (bytes: number[], offset = 0): boolean =>
    bytes.every((byte, index) => buffer[offset + index] === byte);

  const ascii = (offset: number, length: number): string => buffer.subarray(offset, offset + length).toString("latin1");

  if (startsWith([0x89, 0x50, 0x4e, 0x47])) return "image/png";
  if (startsWith([0xff, 0xd8, 0xff])) return "image/jpeg";
  if (isPlausibleGif(buffer)) return "image/gif";
  if (ascii(0, 4) === "RIFF" && ascii(8, 4) === "WEBP") return "image/webp";
  // A two-byte `BM` signature is far too weak: any text starting with "BM"
  // matched. A real BMP carries two zero reserved fields, a plausible file-size
  // field and a pixel-data offset past the 14-byte header.
  if (ascii(0, 2) === "BM" && isPlausibleBmp(buffer)) return "image/bmp";
  if (startsWith([0x49, 0x49, 0x2a, 0x00]) || startsWith([0x4d, 0x4d, 0x00, 0x2a])) return "image/tiff";
  if (ascii(4, 4) === "ftyp") {
    const brand = ascii(8, 4);
    if (brand.startsWith("qt")) return "video/quicktime";
    if (brand.startsWith("avif") || brand.startsWith("avis")) return "image/avif";
    if (brand.startsWith("M4A")) return "audio/mp4";
    // Every HEIF image brand, not just three spellings: `hevc`/`hevx`/`msf1`/
    // `heim`/`heis` used to fall through to the `video/mp4` catch-all, so a real
    // HEIC image was relabelled as video and an image-only model rejected it.
    if (HEIF_IMAGE_BRANDS.has(brand)) return "image/heic";
    return "video/mp4";
  }
  if (ascii(0, 4) === "%PDF") return "application/pdf";
  if (isPlausibleId3(buffer) || startsWith([0xff, 0xfb]) || startsWith([0xff, 0xf3])) return "audio/mpeg";
  if (ascii(0, 4) === "RIFF" && ascii(8, 4) === "WAVE") return "audio/wav";
  if (ascii(0, 4) === "OggS") return "audio/ogg";
  if (ascii(0, 4) === "fLaC") return "audio/flac";
  if (startsWith([0x1a, 0x45, 0xdf, 0xa3])) return "video/webm";
  return undefined;
}
