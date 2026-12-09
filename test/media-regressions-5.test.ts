/**
 * Regression tests for the accepted media findings M1-M4.
 *
 * M1/M2 pin the magic-byte sniffer: every HEIF image brand must be recognised as
 * an image, while three ASCII bytes (`GIF`, `ID3`) are no longer enough to
 * override a correct declared type. M3 pins the request byte budget against a
 * `NaN` admission, which used to switch the cap off forever. M4 pins the
 * case-insensitive `DATA:` scheme in the resolver and on the OpenAI surface.
 *
 * All media is generated locally; no network, no live OpenCode server.
 */
import os from "node:os";
import { describe, expect, it } from "vitest";
import { loadConfig, resetConfigCache, type Config } from "../src/config.js";
import { sniffMime } from "../src/media/mime.js";
import { createMediaBudget, resolveAttachment } from "../src/media/resolve.js";
import { buildServer } from "../src/server.js";
import type { InternalRequest } from "../src/types/internal.js";
import { createTestContext } from "./helpers/context.js";

const AUTH = { authorization: "Bearer test-key" };

/** 1x1 transparent PNG. */
const PNG_BASE64 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

/** Build a test configuration without touching the developer's real installation. */
function config(overrides: Partial<Config> = {}): Config {
  resetConfigCache();
  return loadConfig({
    dataDir: os.tmpdir(),
    workdir: os.tmpdir(),
    logLevel: "silent",
    metricsEnabled: false,
    ...overrides,
  } as Partial<Config>);
}

/**
 * A minimal ISO-BMFF header: 4-byte big-endian box size, `ftyp` at offset 4 and
 * the major brand at offset 8, then padding. This is the exact prefix a HEIC
 * still and an MP4 file share.
 */
function isoBmff(brand: string): Buffer {
  const buffer = Buffer.alloc(24);
  buffer.writeUInt32BE(buffer.length, 0);
  buffer.write("ftyp", 4, "latin1");
  buffer.write(brand, 8, "latin1");
  return buffer;
}

// ---------------------------------------------------------------------- M1 ---

describe("M1 ISO-BMFF HEIF image brands sniff as image/heic", () => {
  it.each(["heic", "heix", "hevc", "hevx", "heim", "heis", "mif1", "msf1"])(
    "sniffs the %s brand as image/heic even over a declared HEIC type",
    (brand) => {
      expect(sniffMime(isoBmff(brand), "image/heic")).toBe("image/heic");
    },
  );

  it("keeps AVIF as image/avif and a real MP4 brand as video/mp4", () => {
    expect(sniffMime(isoBmff("avif"), "image/heic")).toBe("image/avif");
    // The HEIF table is exhaustive by brand, not by constructor: the MP4 family
    // still falls through to the video catch-all.
    expect(sniffMime(isoBmff("mp41"), "image/heic")).toBe("video/mp4");
  });

  it("resolves a HEVC-branded still as an image attachment", async () => {
    const attachment = await resolveAttachment(
      { base64: isoBmff("hevc").toString("base64"), mime: "image/heic" },
      config(),
    );

    expect(attachment.kind).toBe("image");
    expect(attachment.mime).toBe("image/heic");
  });
});

// ---------------------------------------------------------------------- M2 ---

describe("M2 full GIF and ID3v2 headers are required", () => {
  it("leaves declared text alone when it merely starts with GIF or ID3", () => {
    // Three ASCII bytes are not a magic number: a plain document used to be
    // advertised as an image/audio attachment and rejected by a text-only model.
    expect(sniffMime(Buffer.from("GIF is a graphics interchange format."), "text/plain")).toBe("text/plain");
    expect(sniffMime(Buffer.from("ID3 tags describe an MP3."), "text/plain")).toBe("text/plain");
  });

  it("still sniffs a real GIF header and a real ID3v2 tag", () => {
    expect(sniffMime(Buffer.concat([Buffer.from("GIF89a"), Buffer.alloc(10)]), "text/plain")).toBe("image/gif");

    // `ID3` + version 4 + revision 0 + flags 0, then padding.
    const id3 = Buffer.concat([Buffer.from([0x49, 0x44, 0x33, 0x04, 0x00, 0x00]), Buffer.alloc(10)]);
    expect(sniffMime(id3, "text/plain")).toBe("audio/mpeg");
  });
});

// ---------------------------------------------------------------------- M3 ---

describe("M3 a NaN admission does not disable the byte cap", () => {
  it("refuses NaN, keeps usedBytes finite and still enforces the cap", () => {
    const budget = createMediaBudget({ maxCount: 4, maxBytes: 1000 });

    expect(budget.admit(Number.NaN)).toBe(false);
    // `Math.max(0, Math.trunc(NaN))` left the ledger at `NaN`, and every
    // comparison against `NaN` is false: the cap disappeared forever.
    expect(Number.isFinite(budget.usedBytes)).toBe(true);
    expect(budget.usedBytes).toBe(0);

    expect(budget.admit(1_000_000)).toBe(false);
    expect(budget.usedBytes).toBe(0);

    // The ledger still admits what fits and refuses what would cross the cap.
    expect(budget.admit(1000)).toBe(true);
    expect(budget.usedBytes).toBe(1000);
    expect(budget.admit(1)).toBe(false);
  });
});

// ---------------------------------------------------------------------- M4 ---

describe("M4 an uppercase DATA: URI is a legal inline payload", () => {
  it("resolves DATA:text/plain;base64,... like the lowercase spelling", async () => {
    const upper = await resolveAttachment({ dataUri: "DATA:text/plain;base64,aGVsbG8=" }, config());
    const lower = await resolveAttachment({ dataUri: "data:text/plain;base64,aGVsbG8=" }, config());

    // URI schemes are case-insensitive (RFC 3986 §3.1): both spellings carry the
    // same inline payload and must resolve identically.
    expect(upper.mime).toBe(lower.mime);
    expect(upper.data).toBe(lower.data);
    expect(upper.mime).toBe("text/plain");
    expect(upper.size).toBe(5);
  });

  it("accepts DATA:image/png on /v1/chat/completions instead of rejecting the protocol", async () => {
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({ onRun: (request) => captured.push(request) });
    const app = await buildServer(ctx);
    try {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: {
          // Image-capable model: the inline PNG must be a valid attachment, not a
          // URL the resolver rejects.
          model: "opencode/deepseek-v4.1-flash-free",
          messages: [
            {
              role: "user",
              content: [
                { type: "text", text: "describe" },
                { type: "image_url", image_url: { url: `DATA:image/png;base64,${PNG_BASE64}` } },
              ],
            },
          ],
        },
      });

      const body = response.json() as { error?: { code?: string; message?: string } };
      const protocolRejection =
        response.statusCode === 400 &&
        (body.error?.message ?? "").includes("Unsupported attachment URL protocol");
      expect(protocolRejection, JSON.stringify(body)).toBe(false);
      expect(body.error?.code).not.toBe("invalid_attachment");
      expect(response.statusCode).toBe(200);
      expect(captured[0]?.messages[0]?.attachments?.[0]?.mime).toBe("image/png");
    } finally {
      await app.close();
    }
  });
});