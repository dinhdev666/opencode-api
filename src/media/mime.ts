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

/** Look up a MIME type from a file name or extension. */
export function extensionToMime(extension: string): string | undefined {
  const normalised = extension.startsWith(".") ? extension : path.extname(extension);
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
  return fallback ? normalise(fallback) : "application/octet-stream";
}

function detectFromMagic(buffer: Buffer): string | undefined {
  if (buffer.length < 4) return undefined;

  const startsWith = (bytes: number[], offset = 0): boolean =>
    bytes.every((byte, index) => buffer[offset + index] === byte);

  const ascii = (offset: number, length: number): string => buffer.subarray(offset, offset + length).toString("latin1");

  if (startsWith([0x89, 0x50, 0x4e, 0x47])) return "image/png";
  if (startsWith([0xff, 0xd8, 0xff])) return "image/jpeg";
  if (ascii(0, 3) === "GIF") return "image/gif";
  if (ascii(0, 4) === "RIFF" && ascii(8, 4) === "WEBP") return "image/webp";
  if (ascii(0, 2) === "BM") return "image/bmp";
  if (startsWith([0x49, 0x49, 0x2a, 0x00]) || startsWith([0x4d, 0x4d, 0x00, 0x2a])) return "image/tiff";
  if (ascii(4, 4) === "ftyp") {
    const brand = ascii(8, 4);
    if (brand.startsWith("qt")) return "video/quicktime";
    if (brand.startsWith("avif") || brand.startsWith("avis")) return "image/avif";
    if (brand.startsWith("M4A")) return "audio/mp4";
    if (brand.startsWith("heic") || brand.startsWith("heix") || brand.startsWith("mif1")) return "image/heic";
    return "video/mp4";
  }
  if (ascii(0, 4) === "%PDF") return "application/pdf";
  if (ascii(0, 3) === "ID3" || startsWith([0xff, 0xfb]) || startsWith([0xff, 0xf3])) return "audio/mpeg";
  if (ascii(0, 4) === "RIFF" && ascii(8, 4) === "WAVE") return "audio/wav";
  if (ascii(0, 4) === "OggS") return "audio/ogg";
  if (ascii(0, 4) === "fLaC") return "audio/flac";
  if (startsWith([0x1a, 0x45, 0xdf, 0xa3])) return "video/webm";
  return undefined;
}
