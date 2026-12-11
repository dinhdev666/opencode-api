import http from "node:http";
import https from "node:https";
import { EventEmitter } from "node:events";
import type { LookupAddress, LookupOptions } from "node:dns";
import dns from "node:dns/promises";
import { constants as fsConstants } from "node:fs";
import fsp from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import net, { type AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import zlib from "node:zlib";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { loadConfig, resetConfigCache, type Config } from "../src/config.js";
import { ApiError } from "../src/errors.js";
import {
  buildDataUri,
  createMediaBudget,
  formatOmissionNote,
  isPrivateHost,
  isWithinRoots,
  resolveAttachment,
  resolveAttachments,
  setMediaLogger,
  type MediaSource,
} from "../src/media/resolve.js";
import {
  extensionToMime,
  isAudio,
  isImage,
  isPdf,
  isTextual,
  isVideo,
  kindFromMime,
  normaliseMimeType,
  sniffMime,
} from "../src/media/mime.js";

/** 1x1 transparent PNG. */
const PNG_BASE64 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
const PNG_BUFFER = Buffer.from(PNG_BASE64, "base64");

/**
 * POSIX mode bits are the only portable way to make a file unreadable here.
 * Windows ACLs do not map onto `chmod` and uid 0 bypasses the mode, so the
 * assertion is skipped there instead of pretending to test it.
 */
const canEnforceFileModes = process.platform !== "win32" && process.getuid?.() !== 0;

/** Poll until `predicate` holds, or fail instead of hanging the suite. */
async function waitFor(predicate: () => boolean, timeoutMs = 2_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error("timed out waiting for the media fixture server");
}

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

/** Listen on loopback and return the assigned port. */
async function listen(server: http.Server | net.Server): Promise<number> {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return (server.address() as AddressInfo).port;
}

/** Sockets the server currently has open. */
async function countConnections(server: http.Server): Promise<number> {
  return new Promise<number>((resolve, reject) => {
    server.getConnections((error, count) => (error ? reject(error) : resolve(count)));
  });
}

/** Resolve a source and return the `ApiError` it rejected with. */
async function mediaFailure(
  source: MediaSource,
  options: Config,
  requestOptions: { signal?: AbortSignal } = {},
): Promise<ApiError> {
  try {
    await resolveAttachment(source, options, requestOptions);
  } catch (error) {
    if (error instanceof ApiError) return error;
    throw error;
  }
  throw new Error("expected the media resolution to fail");
}

afterEach(() => {
  vi.restoreAllMocks();
  setMediaLogger(undefined);
});

describe("mime helpers", () => {
  it("classifies MIME families", () => {
    expect(isImage("image/png")).toBe(true);
    expect(isAudio("audio/mpeg")).toBe(true);
    expect(isVideo("video/mp4")).toBe(true);
    expect(isPdf("application/pdf")).toBe(true);
    expect(isTextual("text/plain")).toBe(true);
    expect(isImage("application/pdf")).toBe(false);
  });

  it("maps extensions to MIME types", () => {
    expect(extensionToMime(".png")).toBe("image/png");
    expect(extensionToMime("photo.JPEG")).toBe("image/jpeg");
    // A bare extension (no dot, no file name) is documented as accepted.
    expect(extensionToMime("png")).toBe("image/png");
    expect(extensionToMime(" PNG ")).toBe("image/png");
    expect(extensionToMime(".unknown")).toBeUndefined();
    expect(extensionToMime("")).toBeUndefined();
  });

  it("derives attachment kinds", () => {
    expect(kindFromMime("image/webp")).toBe("image");
    expect(kindFromMime("audio/wav")).toBe("audio");
    expect(kindFromMime("video/webm")).toBe("video");
    expect(kindFromMime("application/pdf")).toBe("document");
    expect(kindFromMime("text/csv")).toBe("text");
    expect(kindFromMime("application/zip")).toBe("binary");
  });

  it("sniffs magic bytes", () => {
    expect(sniffMime(PNG_BUFFER)).toBe("image/png");
    expect(sniffMime(Buffer.from("%PDF-1.7"))).toBe("application/pdf");
    expect(sniffMime(Buffer.from("RIFF0000WAVE"))).toBe("audio/wav");
    expect(sniffMime(Buffer.from("unknown"), "text/plain")).toBe("text/plain");
    expect(sniffMime(Buffer.from("unknown"))).toBe("application/octet-stream");
    // The fallback goes through the same validator as a declaration: a comma or
    // CRLF must not reach a `data:` URI.
    expect(sniffMime(Buffer.from("unknown"), "image/png,text/html")).toBe("application/octet-stream");
    expect(sniffMime(Buffer.from("unknown"), "image/png\r\nx")).toBe("application/octet-stream");
  });

  it("does not treat text that merely starts with BM as a bitmap", () => {
    // Two bytes were enough to override an explicit `text/plain`, so a plain
    // document reached a text-only model as `image/bmp` and failed
    // `unsupported_modality`.
    expect(sniffMime(Buffer.from("BMW is a car brand"), "text/plain")).toBe("text/plain");
    expect(sniffMime(Buffer.from("BM"))).toBe("application/octet-stream");

    // A real BMP header (14-byte header, zero reserved fields, pixel data past it)
    // is still recognised.
    const bmp = Buffer.alloc(20);
    bmp.write("BM", 0, "latin1");
    bmp.writeUInt32LE(20, 2);
    bmp.writeUInt32LE(0, 6);
    bmp.writeUInt32LE(14, 10);
    expect(sniffMime(bmp)).toBe("image/bmp");
  });

  it("rejects a MIME value that is not a type/subtype token (SEC-07)", () => {
    expect(normaliseMimeType("image/png; charset=binary")).toBe("image/png");
    expect(normaliseMimeType("IMAGE/PNG")).toBe("image/png");
    expect(normaliseMimeType("image/svg+xml")).toBe("image/svg+xml");
    expect(
      normaliseMimeType("application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
    ).toBe("application/vnd.openxmlformats-officedocument.wordprocessingml.document");
    // A comma ends the media type early in `data:<mime>;base64,...`, so it must
    // not survive; neither must a control character or free-form text.
    expect(normaliseMimeType("image/png,text/html")).toBeUndefined();
    expect(normaliseMimeType("image/png\r\nx")).toBeUndefined();
    expect(normaliseMimeType("not a mime")).toBeUndefined();
    expect(normaliseMimeType("")).toBeUndefined();
  });
});

describe("resolveAttachment", () => {
  it("decodes a data URI", async () => {
    const attachment = await resolveAttachment({ dataUri: `data:image/png;base64,${PNG_BASE64}` }, config());
    expect(attachment.mime).toBe("image/png");
    expect(attachment.kind).toBe("image");
    expect(attachment.size).toBe(PNG_BUFFER.byteLength);
    expect(attachment.data).toBe(PNG_BASE64);
  });

  it("decodes a bare base64 payload and sniffs the type", async () => {
    const attachment = await resolveAttachment({ base64: PNG_BASE64, name: "picture" }, config());
    expect(attachment.mime).toBe("image/png");
    expect(attachment.kind).toBe("image");
  });

  it("prefers the sniffed type over a wrong declaration", async () => {
    const attachment = await resolveAttachment(
      { dataUri: `data:text/plain;base64,${PNG_BASE64}`, name: "trick.txt" },
      config(),
    );
    expect(attachment.mime).toBe("image/png");
  });

  it("rejects malformed base64", async () => {
    await expect(resolveAttachment({ base64: "!!!not-base64!!!" }, config())).rejects.toBeInstanceOf(ApiError);
  });

  it("rejects a base64 payload whose length cannot decode (P-08)", async () => {
    // `Buffer.from(value, "base64")` silently drops a dangling character, so a
    // corrupted payload used to be inlined as shortened media instead of the
    // documented 400. `"AAAAA"` decoded to three bytes and `"AAA=="` to two.
    for (const payload of ["A", "AAAAA", "AAA==", "AA=", "QUJD=", "QUJD=="]) {
      await expect(
        resolveAttachment({ base64: payload, mime: "text/plain" }, config()),
        payload,
      ).rejects.toMatchObject({ code: "invalid_attachment", status: 400 });
    }
  });

  it("still accepts every canonical padded and unpadded base64 length (P-08)", async () => {
    for (const text of ["A", "AB", "ABC", "ABCD", "ABCDE"]) {
      const padded = Buffer.from(text).toString("base64");
      // Unpadded base64 is the same payload without its `=` run and stays valid.
      for (const payload of [padded, padded.replace(/=+$/, "")]) {
        const attachment = await resolveAttachment({ base64: payload, mime: "text/plain" }, config());
        expect(Buffer.from(attachment.data, "base64").toString("utf8"), payload).toBe(text);
      }
    }
  });

  it("does not treat a ;base64 prefix parameter as the base64 flag (P-09)", async () => {
    // `;base64foo=1` is a different parameter that merely starts with `base64`;
    // matching it as a prefix decoded the literal payload as base64 garbage.
    const attachment = await resolveAttachment({ dataUri: "data:text/plain;base64foo=1,hello" }, config());

    expect(attachment.mime).toBe("text/plain");
    expect(Buffer.from(attachment.data, "base64").toString("utf8")).toBe("hello");
  });

  it("enforces the per-attachment size limit", async () => {
    await expect(
      resolveAttachment({ dataUri: `data:image/png;base64,${PNG_BASE64}` }, config({ maxAttachmentBytes: 10 })),
    ).rejects.toMatchObject({ code: "attachment_too_large" });
  });

  it("rejects a source with no payload", async () => {
    await expect(resolveAttachment({}, config())).rejects.toMatchObject({ code: "invalid_attachment" });
  });

  it("refuses an oversized base64 payload before decoding it (SEC-06)", async () => {
    const limit = 64;
    const maxEncoded = Math.ceil((limit * 4) / 3) + 4;
    const payload = "A".repeat(maxEncoded + 1);
    const fromSpy = vi.spyOn(Buffer, "from");

    await expect(resolveAttachment({ base64: payload, mime: "text/plain" }, config({ maxAttachmentBytes: limit }))).rejects.toMatchObject({
      code: "attachment_too_large",
      status: 400,
    });

    // The encoded-length bound rejected it, so no decoded copy was allocated.
    expect(
      fromSpy.mock.calls.some((call) => (call as unknown as unknown[])[1] === "base64"),
    ).toBe(false);
    fromSpy.mockRestore();
  });

  it("refuses an oversized base64 data URI before decoding it (SEC-06)", async () => {
    const limit = 64;
    const maxEncoded = Math.ceil((limit * 4) / 3) + 4;
    const payload = "A".repeat(maxEncoded + 1);
    const fromSpy = vi.spyOn(Buffer, "from");

    await expect(
      resolveAttachment({ dataUri: `data:text/plain;base64,${payload}` }, config({ maxAttachmentBytes: limit })),
    ).rejects.toMatchObject({ code: "attachment_too_large", status: 400 });

    expect(
      fromSpy.mock.calls.some((call) => (call as unknown as unknown[])[1] === "base64"),
    ).toBe(false);
    fromSpy.mockRestore();
  });

  it("accepts a payload that decodes to exactly the cap (SEC-06)", async () => {
    // "QUJD" decodes to the three ASCII bytes "ABC": the encoded-length bound
    // must round up, not truncate, or a payload at the limit is refused.
    const attachment = await resolveAttachment(
      { base64: "QUJD", mime: "text/plain" },
      config({ maxAttachmentBytes: 3 }),
    );

    expect(attachment.size).toBe(3);
    expect(attachment.mime).toBe("text/plain");
  });

  it("still accepts whitespace inside a base64 payload (SEC-06)", async () => {
    const split = `${PNG_BASE64.slice(0, 20)}\n   ${PNG_BASE64.slice(20)}`;

    const attachment = await resolveAttachment({ base64: split }, config());

    expect(attachment.data).toBe(PNG_BASE64);
    expect(attachment.mime).toBe("image/png");
  });

  it("never embeds a declared MIME value that is not a type/subtype token (SEC-07)", async () => {
    const payload = Buffer.from("plain text, no magic bytes").toString("base64");

    for (const mime of ["image/png,text/html", "image/png\r\nx", "not a mime"]) {
      const attachment = await resolveAttachment({ base64: payload, mime }, config());
      const uri = buildDataUri(attachment);

      expect(attachment.mime).toBe("application/octet-stream");
      expect(uri.startsWith("data:application/octet-stream;base64,")).toBe(true);
      expect(uri).not.toContain("text/html");
      expect(uri).not.toContain("\r");
      expect(uri).not.toContain(mime);
    }
  });

  it("keeps a valid exotic MIME declaration unchanged (SEC-07)", async () => {
    const payload = Buffer.from("plain text, no magic bytes").toString("base64");
    const exotic = [
      "image/svg+xml",
      "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ];

    for (const mime of exotic) {
      const attachment = await resolveAttachment({ base64: payload, mime }, config());

      expect(attachment.mime).toBe(mime);
      expect(buildDataUri(attachment)).toBe(`data:${mime};base64,${payload}`);
    }
  });

  it("rejects multiple sources", async () => {
    await expect(
      resolveAttachment({ base64: PNG_BASE64, url: "https://example.com/x.png" }, config()),
    ).rejects.toMatchObject({ code: "invalid_attachment" });
  });

  it("shares a request budget across sequential resolveAttachment calls", async () => {
    const budget = createMediaBudget({ maxCount: 1, maxBytes: 1024 });

    const attachment = await resolveAttachment(
      { dataUri: `data:image/png;base64,${PNG_BASE64}` },
      config(),
      { budget },
    );

    expect(attachment.size).toBe(PNG_BUFFER.byteLength);
    // Only the bytes actually retained are booked against the request budget.
    expect(budget.usedCount).toBe(1);
    expect(budget.usedBytes).toBe(PNG_BUFFER.byteLength);

    await expect(
      resolveAttachment({ dataUri: `data:image/png;base64,${PNG_BASE64}` }, config(), { budget }),
    ).rejects.toMatchObject({ code: "attachment_omitted", status: 400 });
  });

  it("caps a budgeted attachment at the budget's byte ceiling and releases the slot on failure", async () => {
    const budget = createMediaBudget({ maxCount: 4, maxBytes: PNG_BUFFER.byteLength - 1 });

    await expect(
      resolveAttachment({ dataUri: `data:image/png;base64,${PNG_BASE64}` }, config(), { budget }),
    ).rejects.toMatchObject({ code: "attachment_too_large" });

    // A failed resolution must not leak the count slot: the next source may
    // still be tried.
    expect(budget.usedCount).toBe(0);
    expect(budget.usedBytes).toBe(0);
  });

  it("formats the omission note the prompt builder appends", () => {
    expect(formatOmissionNote([], { maxCount: 16, maxBytes: 1024 })).toBe("");

    const note = formatOmissionNote(
      [
        { index: 0, name: "a.png", reason: "count" },
        { index: 1, reason: "bytes" },
      ],
      { maxCount: 16, maxBytes: 1024 },
    );

    expect(note).toBe(
      "[attachments omitted: a.png (over the 16-file limit), attachment #2" +
        " - the request exceeded the 1024-byte combined attachment budget]",
    );
  });

  it("builds a data URI", () => {
    expect(buildDataUri({ data: "AAAA", mime: "image/png" })).toBe("data:image/png;base64,AAAA");
  });

  describe("remote URLs", () => {
    let server: http.Server;
    let baseUrl: string;
    let port = 0;
    /** Requests that actually reached the fixture server. */
    let hits = 0;
    /** Fixture requests currently being answered. */
    let inFlight = 0;
    /** Highest value `inFlight` reached since the last reset. */
    let maxInFlight = 0;
    /** True once the never-ending `/slow` response lost its socket. */
    let slowClosed = false;
    /** Bytes served by `/small`. */
    const SMALL_BUFFER = Buffer.alloc(1_000, 3);

    beforeAll(async () => {
      server = http.createServer((request, response) => {
        hits += 1;
        inFlight += 1;
        maxInFlight = Math.max(maxInFlight, inFlight);
        response.on("close", () => {
          inFlight -= 1;
        });
        // The budget tests append a cache-busting `?i=` so every source has a
        // distinct origin; route on the path only.
        const route = request.url?.split("?")[0] ?? "";

        if (route === "/image.png") {
          response.writeHead(200, { "content-type": "image/png" });
          response.end(PNG_BUFFER);
          return;
        }
        if (route === "/no-type") {
          response.writeHead(200);
          response.end(PNG_BUFFER);
          return;
        }
        if (route === "/big") {
          response.writeHead(200, { "content-type": "image/png" });
          response.end(Buffer.alloc(4096, 1));
          return;
        }
        if (route === "/gzip") {
          // 234 bytes on the wire for a PNG that decodes to more: the transfer
          // cap alone would accept it (A7).
          const compressed = zlib.gzipSync(PNG_BUFFER);
          response.writeHead(200, {
            "content-type": "image/png",
            "content-encoding": "gzip",
            "content-length": String(compressed.byteLength),
          });
          response.end(compressed);
          return;
        }
        if (route === "/small") {
          response.writeHead(200, {
            "content-type": "application/octet-stream",
            "content-length": String(SMALL_BUFFER.byteLength),
          });
          response.end(SMALL_BUFFER);
          return;
        }
        if (route === "/chunked") {
          // Deliberately no `content-length`: the body arrives chunked, so
          // `resolveUrl()` has no declared length to hand `collectBounded()`
          // (P1-3). The bytes must still come back exactly as sent.
          response.writeHead(200, {
            "content-type": "application/octet-stream",
            "transfer-encoding": "chunked",
          });
          response.write(SMALL_BUFFER.subarray(0, 400));
          response.write(SMALL_BUFFER.subarray(400));
          response.end();
          return;
        }
        if (route === "/chunked-big") {
          // Chunked and over the cap, so the byte bound must be enforced while
          // the body is read instead of from a declaration that does not exist.
          const oversized = Buffer.alloc(4_096, 1);
          response.writeHead(200, {
            "content-type": "application/octet-stream",
            "transfer-encoding": "chunked",
          });
          response.write(oversized.subarray(0, 2_048));
          response.write(oversized.subarray(2_048));
          response.end();
          return;
        }
        if (route === "/tick") {
          // Answers after a delay, so overlapping workers are observable.
          setTimeout(() => {
            if (response.destroyed) return;
            response.writeHead(200, {
              "content-type": "image/png",
              "content-length": String(PNG_BUFFER.byteLength),
            });
            response.end(PNG_BUFFER);
          }, 30);
          return;
        }
        if (route === "/boom") {
          response.writeHead(500);
          response.end();
          return;
        }
        if (route === "/slow") {
          // Never ends: only an abort (or the fetch timeout) can settle this.
          response.on("close", () => {
            slowClosed = true;
          });
          response.writeHead(200, { "content-type": "image/png" });
          return;
        }
        response.writeHead(404);
        response.end();
      });
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const address = server.address() as AddressInfo;
      port = address.port;
      baseUrl = `http://127.0.0.1:${address.port}`;
    });

    afterAll(async () => {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    });

    it("downloads and inlines remote media", async () => {
      const attachment = await resolveAttachment(
        { url: `${baseUrl}/image.png` },
        config({ allowRemoteMediaUrls: true, allowPrivateMediaUrls: true }),
      );
      expect(attachment.mime).toBe("image/png");
      // `origin` is host plus pathname only (P16); the scheme is not retained.
      expect(attachment.origin).toBe(`${new URL(baseUrl).host}/image.png`);
      expect(attachment.size).toBe(PNG_BUFFER.byteLength);
    });

    it("falls back to sniffing when the server omits a content type", async () => {
      const attachment = await resolveAttachment(
        { url: `${baseUrl}/no-type` },
        config({ allowPrivateMediaUrls: true }),
      );
      expect(attachment.mime).toBe("image/png");
    });

    it("rejects oversized downloads", async () => {
      await expect(
        resolveAttachment(
          { url: `${baseUrl}/big` },
          config({ allowPrivateMediaUrls: true, maxAttachmentBytes: 100 }),
        ),
      ).rejects.toMatchObject({ code: "attachment_too_large" });
    });

    it("refuses private addresses when configured", async () => {
      await expect(
        resolveAttachment({ url: `${baseUrl}/image.png` }, config({ allowPrivateMediaUrls: false })),
      ).rejects.toMatchObject({ code: "private_media_blocked" });
    });

    it("refuses private addresses by default, with no configuration at all (A1)", async () => {
      // The loopback fixture is exactly the address the SSRF guard exists for;
      // flipping the default must reject it without any explicit override.
      await expect(resolveAttachment({ url: `${baseUrl}/image.png` }, config())).rejects.toMatchObject({
        code: "private_media_blocked",
      });
    });

    it("refuses a compressed download instead of capping its transfer size (A7)", async () => {
      await expect(
        resolveAttachment({ url: `${baseUrl}/gzip` }, config({ allowPrivateMediaUrls: true })),
      ).rejects.toMatchObject({ code: "attachment_download_failed" });
    });

    it("refuses remote media when disabled", async () => {
      await expect(
        resolveAttachment({ url: `${baseUrl}/image.png` }, config({ allowRemoteMediaUrls: false })),
      ).rejects.toMatchObject({ code: "remote_media_disabled" });
    });

    it("returns the exact bytes when the declared length matches", async () => {
      // `collectBounded` copies straight into one `content-length`-sized
      // allocation on this path instead of building a chunk list and then paying
      // `Buffer.concat()` for a second full copy. The payload must be identical.
      const attachment = await resolveAttachment({ url: `${baseUrl}/small` }, config({ allowPrivateMediaUrls: true }));
      expect(attachment.size).toBe(1_000);
      expect(Buffer.from(attachment.data, "base64")).toEqual(Buffer.alloc(1_000, 3));
    });

    it("accepts a chunked body with no declared length", async () => {
      // The common case the fast path must not break: no `content-length`, so the
      // chunk list is used exactly as before.
      const attachment = await resolveAttachment(
        { url: `${baseUrl}/no-type` },
        config({ allowPrivateMediaUrls: true }),
      );
      expect(Buffer.from(attachment.data, "base64")).toEqual(PNG_BUFFER);
    });

    it("returns the exact bytes for a chunked body with no declared length (P1-3)", async () => {
      // The server sends `Transfer-Encoding: chunked` and no `content-length`, so
      // there is no declared length to preallocate from. Zero must be treated as
      // "unknown": `Buffer.allocUnsafe(0)` made `filling` true and the very first
      // chunk fall back to the chunk list the fast path exists to avoid.
      const attachment = await resolveAttachment(
        { url: `${baseUrl}/chunked` },
        config({ allowPrivateMediaUrls: true }),
      );

      expect(attachment.size).toBe(SMALL_BUFFER.byteLength);
      expect(Buffer.from(attachment.data, "base64")).toEqual(SMALL_BUFFER);
    });

    it("still caps a chunked body that declares no length (P1-3)", async () => {
      await expect(
        resolveAttachment(
          { url: `${baseUrl}/chunked-big` },
          config({ allowPrivateMediaUrls: true, maxAttachmentBytes: 100 }),
        ),
      ).rejects.toMatchObject({ code: "attachment_too_large" });
    });

    it("reports a failed download", async () => {
      await expect(
        resolveAttachment({ url: `${baseUrl}/missing.png` }, config({ allowPrivateMediaUrls: true })),
      ).rejects.toMatchObject({ code: "attachment_download_failed" });
    });

    it("collapses transport failures instead of exposing a connect oracle (SEC-02)", async () => {
      // A port nothing listens on, and a port that answers something that is not
      // HTTP: both used to be reported verbatim (`ECONNREFUSED`,
      // `Parse Error: Expected HTTP/, RTSP/ or ICE/`), which let an authenticated
      // caller probe arbitrary host:port pairs through the gateway.
      const closed = http.createServer();
      const closedPort = await listen(closed);
      await new Promise<void>((resolve) => closed.close(() => resolve()));

      const rawSockets = new Set<net.Socket>();
      const raw = net.createServer((socket) => {
        rawSockets.add(socket);
        socket.on("close", () => rawSockets.delete(socket));
        socket.write("SMTP 220 ready\r\n");
      });
      const rawPort = await listen(raw);
      const reasons: string[] = [];
      setMediaLogger({
        debug: (details) => {
          const reason = details["reason"];
          if (typeof reason === "string") reasons.push(reason);
        },
      });

      try {
        const refused = await mediaFailure(
          { url: `http://user:s3cret@127.0.0.1:${closedPort}/x.png` },
          config({ allowRemoteMediaUrls: true, allowPrivateMediaUrls: true }),
        );
        const notHttp = await mediaFailure(
          { url: `http://127.0.0.1:${rawPort}/x.png` },
          config({ allowRemoteMediaUrls: true, allowPrivateMediaUrls: true }),
        );

        expect(refused).toMatchObject({ status: 400, code: "attachment_download_failed" });
        expect(notHttp).toMatchObject({ status: 400, code: "attachment_download_failed" });
        expect(refused.message).toBe("Attachment download failed.");
        expect(notHttp.message).toBe(refused.message);
        expect(refused.message).not.toContain("ECONNREFUSED");
        expect(notHttp.message).not.toContain("Parse Error");
        // The userinfo is dropped by the request (`host: url.host`, no `auth`), so
        // echoing it back would leak a secret the download never used.
        expect(refused.message).not.toContain("s3cret");
        expect(refused.message).not.toContain("user:");
      } finally {
        for (const socket of rawSockets) socket.destroy();
        await new Promise<void>((resolve) => raw.close(() => resolve()));
      }

      // The operator still gets the transport detail, server-side only.
      expect(reasons).toContain("ECONNREFUSED");
      expect(reasons.some((reason) => reason.startsWith("HPE_"))).toBe(true);
    });

    it("does not echo the raw URL when it cannot be parsed (SEC-02)", async () => {
      const failure = await mediaFailure(
        { url: "http://exa mple.test/x.png?token=super-secret" },
        config({ allowRemoteMediaUrls: true }),
      );

      expect(failure).toMatchObject({ status: 400, code: "invalid_attachment" });
      expect(failure.message).not.toContain("super-secret");
      expect(failure.message).not.toContain("exa mple");
    });

    it("bounds DNS resolution by the fetch budget (SEC-04)", async () => {
      // A resolver that never answers: `dns.lookup()` is `getaddrinfo`-based and
      // takes no timeout, so only the race in the media module can settle this.
      const lookup = vi
        .spyOn(dns, "lookup")
        .mockReturnValue(new Promise<LookupAddress>(() => undefined));
      const startedAt = Date.now();

      await expect(
        resolveAttachment(
          { url: "http://blackhole.example.test/x.png" },
          config({ allowPrivateMediaUrls: false, mediaFetchTimeoutMs: 150 }),
        ),
      ).rejects.toMatchObject({ code: "attachment_download_failed", status: 400 });

      expect(Date.now() - startedAt).toBeLessThan(2_000);
      expect(lookup).toHaveBeenCalled();
    });

    it("returns the standard 400 for an already-aborted signal without resolving or dialling (SEC-04)", async () => {
      const lookup = vi
        .spyOn(dns, "lookup")
        .mockResolvedValue([{ address: "93.184.216.34", family: 4 }] as unknown as LookupAddress);
      const dial = vi.spyOn(http, "request");

      await expect(
        resolveAttachment({ url: "http://media.example.test/x.png" }, config({ allowPrivateMediaUrls: false }), {
          signal: AbortSignal.abort(),
        }),
      ).rejects.toMatchObject({ code: "attachment_download_failed", status: 400 });

      expect(lookup).not.toHaveBeenCalled();
      expect(dial).not.toHaveBeenCalled();
    });

    it("honours a signal that is already aborted", async () => {
      const startedAt = Date.now();
      await expect(
        resolveAttachment({ url: `${baseUrl}/slow` }, config({ allowPrivateMediaUrls: true }), {
          signal: AbortSignal.abort(),
        }),
      ).rejects.toMatchObject({ code: "attachment_download_failed" });
      // The body never ends; without the pre-check this waits for the 15 s fetch timeout.
      expect(Date.now() - startedAt).toBeLessThan(2_000);
    });

    it("blocks a hostname whose DNS answer is private, resolving exactly once", async () => {
      const hitsBefore = hits;
      const lookup = vi
        .spyOn(dns, "lookup")
        .mockResolvedValue([{ address: "127.0.0.1", family: 4 }] as unknown as LookupAddress);

      await expect(
        resolveAttachment(
          { url: `${baseUrl.replace("127.0.0.1", "media.example.test")}/image.png` },
          config({ allowPrivateMediaUrls: false }),
        ),
      ).rejects.toMatchObject({ code: "private_media_blocked" });

      // One lookup per hop: the second, redundant resolution doubled resolver
      // latency and doubled the exposure to a stalled `getaddrinfo`.
      expect(lookup).toHaveBeenCalledTimes(1);
      expect(hits).toBe(hitsBefore);
    });

    it("downloads a public address through the pinned lookup", async () => {
      const realRequest = http.request.bind(http);
      const captured: http.RequestOptions[] = [];
      const requestSpy = vi.spyOn(http, "request").mockImplementation(((
        options: http.RequestOptions,
        callback?: (response: http.IncomingMessage) => void,
      ) => {
        captured.push(options);
        // The fixture only exists on loopback: rewrite the socket target while
        // keeping everything the gateway set, including the pinned lookup.
        return realRequest({ ...options, hostname: "127.0.0.1", port }, callback);
      }) as typeof http.request);
      const lookup = vi
        .spyOn(dns, "lookup")
        .mockResolvedValue([
          { address: "93.184.216.34", family: 4 },
          { address: "2606:2800:220:1:248:1893:25c8:1946", family: 6 },
        ] as unknown as LookupAddress);

      const attachment = await resolveAttachment(
        { url: `http://media.example.test:${port}/image.png` },
        config({ allowPrivateMediaUrls: false }),
      );

      expect(attachment.mime).toBe("image/png");
      expect(attachment.size).toBe(PNG_BUFFER.byteLength);
      expect(attachment.origin).toBe(`media.example.test:${port}/image.png`);
      expect(lookup).toHaveBeenCalledTimes(1);

      const options = captured[0];
      expect(options?.headers).toMatchObject({ host: `media.example.test:${port}` });
      const pinnedLookup = options?.lookup;
      expect(typeof pinnedLookup).toBe("function");
      if (typeof pinnedLookup !== "function") throw new Error("expected a pinned lookup");

      const addresses = await new Promise<LookupAddress[]>((resolve, reject) => {
        pinnedLookup("media.example.test", { all: true } satisfies LookupOptions, (error, address) => {
          if (error) reject(error);
          else if (Array.isArray(address)) resolve(address);
          else reject(new Error("expected all addresses"));
        });
      });
      // The socket target is the validated address, not a fresh resolution. The
      // whole list is pinned so happy-eyeballs can still fail over to the other
      // family; returning one entry disabled that fallback.
      expect(addresses).toEqual([
        { address: "93.184.216.34", family: 4 },
        { address: "2606:2800:220:1:248:1893:25c8:1946", family: 6 },
      ]);

      requestSpy.mockRestore();
      lookup.mockRestore();
    });

    describe("request budget", () => {
      /** Distinct URLs that all hit the same fixture route. */
      const many = (count: number, route: string): MediaSource[] =>
        Array.from({ length: count }, (_, index) => ({ url: `${baseUrl}${route}?i=${index}` }));

      it("fetches at most maxCount sources and reports the rest as omitted, in declaration order", async () => {
        const before = hits;

        const result = await resolveAttachments(many(40, "/image.png"), config({ allowPrivateMediaUrls: true }), {
          budget: createMediaBudget({ maxCount: 3, maxBytes: 1024 * 1024 }),
        });

        expect(result.attachments).toHaveLength(3);
        // `origin` is host plus pathname only (P16): the query string and the
        // scheme are not retained, so three distinct URLs report the same origin.
        const originBase = new URL(baseUrl).host;
        expect(result.attachments.map((attachment) => attachment.origin)).toEqual([
          `${originBase}/image.png`,
          `${originBase}/image.png`,
          `${originBase}/image.png`,
        ]);
        expect(result.omitted).toHaveLength(37);
        expect(result.omitted[0]).toEqual({ index: 3, reason: "count" });
        expect(result.omitted.every((entry) => entry.reason === "count")).toBe(true);
        // Nothing beyond the cap was ever dialled.
        expect(hits - before).toBe(3);
      });

      it("settles the pool when the onOmit sink throws instead of escaping through Promise.all", async () => {
        // `onOmit` is documented public API and is called from inside the worker
        // `try`. An unguarded throw was classified as a download failure: the
        // controller aborted too late for siblings that had already passed the
        // `failure` check, and the sink's own error rejected `Promise.all`, so
        // the `ApiError` rethrow below was skipped.
        const before = hits;
        const seen: number[] = [];

        await expect(
          resolveAttachments(many(6, "/image.png"), config({ allowPrivateMediaUrls: true }), {
            budget: createMediaBudget({ maxCount: 2, maxBytes: 1024 * 1024 }),
            onOmit: (omission) => {
              seen.push(omission.index);
              throw new Error("sink exploded");
            },
          }),
        ).rejects.toThrow("sink exploded");

        // The abort stops the remaining omissions: the two that fit are dialled
        // and nothing beyond the cap is fetched.
        expect(seen).toEqual([2]);
        expect(hits - before).toBe(2);

        // The pool settled and the limiter state is clean, so the next batch on
        // the same fixture still works.
        const after = await resolveAttachments(many(2, "/image.png"), config({ allowPrivateMediaUrls: true }), {
          budget: createMediaBudget({ maxCount: 2, maxBytes: 1024 * 1024 }),
        });
        expect(after.attachments).toHaveLength(2);
      });

      it("never reports more bytes than the source delivered when content-length overstates the body", async () => {
    // The bounded reader preallocates the declared length with `allocUnsafe`, so a
    // body that ends early must never surface the allocation's unwritten tail: the
    // returned size has to describe the bytes actually received. A truncated
    // response is normally rejected by the transport (the assertion accepts that
    // outcome too); when it is not, the size must still be exact.
    const server = net.createServer((socket) => {
      socket.on("error", () => undefined);
      socket.once("data", () => {
        socket.write("HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: 65536\r\nconnection: close\r\n\r\n");
        socket.write("SHORT");
        socket.end();
      });
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as AddressInfo).port;

    try {
      const attachment = await resolveAttachment(
        { url: `http://127.0.0.1:${port}/x.txt` },
        config({ allowPrivateMediaUrls: true, maxAttachmentBytes: 1_000_000 }),
      ).catch((error: unknown) => error as ApiError);

      if (attachment instanceof ApiError) {
        // The transport refused the truncated body, which is the documented
        // outcome; the invariant below is what matters either way.
        expect(attachment.code).toBe("attachment_download_failed");
      } else {
        const bytes = Buffer.from(attachment.data, "base64");
        expect(attachment.size).toBe(bytes.byteLength);
        expect(bytes.byteLength).toBeLessThan(65_536);
        expect(bytes.toString("utf8")).toBe("SHORT");
      }
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("derives the default budget from the config caps", async () => {
        const before = hits;

        const result = await resolveAttachments(
          many(5, "/image.png"),
          config({ allowPrivateMediaUrls: true, maxAttachments: 2 }),
        );

        expect(result.attachments).toHaveLength(2);
        expect(result.omitted).toEqual([
          { index: 2, reason: "count" },
          { index: 3, reason: "count" },
          { index: 4, reason: "count" },
        ]);
        expect(hits - before).toBe(2);
      });

      it("stops fetching once the combined byte budget is reserved", async () => {
        const before = hits;
        // 1 KiB each, a 2 KiB budget and one worker: the first two fit and the
        // rest are refused before a socket is opened.
        const result = await resolveAttachments(many(4, "/small"), config({ allowPrivateMediaUrls: true }), {
          budget: createMediaBudget({ maxCount: 10, maxBytes: 2_000 }),
          concurrency: 1,
        });

        expect(result.attachments.map((attachment) => attachment.size)).toEqual([1_000, 1_000]);
        expect(result.omitted).toEqual([
          { index: 2, reason: "bytes" },
          { index: 3, reason: "bytes" },
        ]);
        expect(hits - before).toBe(2);
      });

      it("bounds in-flight downloads with the configured worker pool", async () => {
        maxInFlight = 0;

        await resolveAttachments(many(12, "/tick"), config({ allowPrivateMediaUrls: true }), { concurrency: 3 });

        expect(maxInFlight).toBeGreaterThan(1);
        expect(maxInFlight).toBeLessThanOrEqual(3);
      });

      it("bounds in-flight downloads with the default worker pool", async () => {
        maxInFlight = 0;

        await resolveAttachments(many(10, "/tick"), config({ allowPrivateMediaUrls: true }));

        expect(maxInFlight).toBeGreaterThan(1);
        expect(maxInFlight).toBeLessThanOrEqual(4);
      });

      it("aborts the in-flight siblings as soon as one part fails", async () => {
        slowClosed = false;
        maxInFlight = 0;
        const started = Date.now();

        await expect(
          resolveAttachments(
            [
              { url: `${baseUrl}/slow` },
              { url: `${baseUrl}/boom` },
              { url: `${baseUrl}/slow` },
              { url: `${baseUrl}/slow` },
            ],
            config({ allowPrivateMediaUrls: true, mediaFetchTimeoutMs: 15_000 }),
            { concurrency: 4 },
          ),
        ).rejects.toMatchObject({ code: "attachment_download_failed" });

        expect(Date.now() - started).toBeLessThan(2_000);
        // The never-ending siblings must have been in flight, otherwise this
        // test would pass without exercising the abort at all.
        expect(maxInFlight).toBeGreaterThan(1);
        // Without the request-level controller they stay open until the 15 s
        // fetch timeout.
        await waitFor(() => slowClosed);
        expect(slowClosed).toBe(true);
      });

      it("chains an already-aborted caller signal to every download", async () => {
        const started = Date.now();

        await expect(
          resolveAttachments(many(8, "/slow"), config({ allowPrivateMediaUrls: true }), {
            signal: AbortSignal.abort(),
          }),
        ).rejects.toMatchObject({ code: "attachment_download_failed" });

        expect(Date.now() - started).toBeLessThan(2_000);
      });

      it("leaves a within-budget request byte-identical", async () => {
        const options = config({ allowPrivateMediaUrls: true });

        const result = await resolveAttachments(
          [{ url: `${baseUrl}/image.png` }, { url: `${baseUrl}/no-type` }],
          options,
        );
        const expected = [
          await resolveAttachment({ url: `${baseUrl}/image.png` }, options),
          await resolveAttachment({ url: `${baseUrl}/no-type` }, options),
        ];

        expect(result.attachments).toEqual(expected);
        expect(result.omitted).toEqual([]);
      });

      it("reports every omission through the onOmit hook", async () => {
        const seen: Array<{ index: number; reason: string }> = [];

        await resolveAttachments(many(3, "/image.png"), config({ allowPrivateMediaUrls: true }), {
          budget: createMediaBudget({ maxCount: 1, maxBytes: 1024 }),
          onOmit: (omission) => seen.push({ index: omission.index, reason: omission.reason }),
        });

        expect(seen).toEqual([
          { index: 1, reason: "count" },
          { index: 2, reason: "count" },
        ]);
      });

      it("rejects a sparse source list instead of silently dropping entries", async () => {
        const sparse: MediaSource[] = [];
        sparse[1] = { dataUri: `data:image/png;base64,${PNG_BASE64}` };

        await expect(resolveAttachments(sparse, config())).rejects.toMatchObject({ code: "invalid_attachment" });
      });
    });

    describe("redirect re-validation (DOC-04)", () => {
      /** Answers the redirect chain; reached through the public fixture host. */
      let hop: http.Server;
      /** The private target a redirect must never reach. */
      let target: http.Server;
      let hopPort = 0;
      let targetPort = 0;
      let targetHits = 0;

      beforeAll(async () => {
        target = http.createServer((_request, response) => {
          targetHits += 1;
          response.writeHead(200, { "content-type": "image/png" });
          response.end(PNG_BUFFER);
        });
        targetPort = await listen(target);

        hop = http.createServer((request, response) => {
          const route = request.url?.split("?")[0] ?? "";
          if (route === "/to-private") {
            response.writeHead(302, { location: `http://127.0.0.1:${targetPort}/image.png` });
            response.end();
            return;
          }
          if (route === "/file-scheme") {
            response.writeHead(302, { location: "file:///etc/passwd" });
            response.end();
            return;
          }
          const chain = /^\/chain\/(\d+)$/.exec(route);
          if (chain) {
            const step = Number(chain[1]);
            if (step >= 10) {
              response.writeHead(200, { "content-type": "image/png" });
              response.end(PNG_BUFFER);
              return;
            }
            response.writeHead(302, { location: `http://media.example.test:${hopPort}/chain/${step + 1}` });
            response.end();
            return;
          }
          response.writeHead(404);
          response.end();
        });
        hopPort = await listen(hop);
      });

      afterAll(async () => {
        hop.closeAllConnections();
        target.closeAllConnections();
        await new Promise<void>((resolve) => hop.close(() => resolve()));
        await new Promise<void>((resolve) => target.close(() => resolve()));
      });

      beforeEach(() => {
        // The public host is dialled at the local fixture while every URL keeps
        // its public name, so the per-hop address guard really runs.
        const realRequest = http.request.bind(http);
        vi.spyOn(http, "request").mockImplementation(((
          options: http.RequestOptions,
          callback?: (response: http.IncomingMessage) => void,
        ) => realRequest({ ...options, hostname: "127.0.0.1", port: hopPort }, callback)) as typeof http.request);
        vi.spyOn(dns, "lookup").mockResolvedValue([
          { address: "93.184.216.34", family: 4 },
        ] as unknown as LookupAddress);
      });

      it("refuses a redirect to a private address and never dials it (DOC-04)", async () => {
        const hitsBefore = targetHits;

        await expect(
          resolveAttachment(
            { url: `http://media.example.test:${hopPort}/to-private` },
            config({ allowRemoteMediaUrls: true, allowPrivateMediaUrls: false }),
          ),
        ).rejects.toMatchObject({ code: "private_media_blocked", status: 400 });

        // The address guard runs on the redirect target *before* a socket is
        // opened for that hop.
        expect(targetHits).toBe(hitsBefore);
      });

      it("fails a chain longer than five hops (DOC-04)", async () => {
        await expect(
          resolveAttachment(
            { url: `http://media.example.test:${hopPort}/chain/0` },
            config({ allowRemoteMediaUrls: true, allowPrivateMediaUrls: false }),
          ),
        ).rejects.toMatchObject({ code: "attachment_download_failed", status: 400 });
      });

      it("destroys the body of a redirect rejected by the scheme allow-list (SEC-03)", async () => {
        for (let attempt = 0; attempt < 8; attempt += 1) {
          await expect(
            resolveAttachment(
              { url: `http://media.example.test:${hopPort}/file-scheme` },
              config({ allowRemoteMediaUrls: true, allowPrivateMediaUrls: true }),
            ),
          ).rejects.toMatchObject({ code: "invalid_attachment", status: 400 });
        }

        // The scheme re-validation used to throw before the body was destroyed, so
        // each 302 to a `file:` Location leaked one keep-alive socket until the
        // agent idle timeout: 8 sequential attachments left 8 sockets open.
        expect(await countConnections(hop)).toBeLessThanOrEqual(1);
      });

      it("refuses an https to http redirect downgrade (M-07)", async () => {
        vi.spyOn(dns, "lookup").mockResolvedValue([
          { address: "93.184.216.34", family: 4 },
        ] as unknown as LookupAddress);
        // The media module talks to `node:https` directly, so the redirect is
        // scripted at that layer: no TLS fixture is needed to assert the rule.
        const requestSpy = vi.spyOn(https, "request").mockImplementation(((
          _options: https.RequestOptions,
        ) => {
          const request = new EventEmitter() as EventEmitter & { end: () => void };
          request.end = (): void => {
            const response = Object.assign(new EventEmitter(), {
              statusCode: 302,
              headers: { location: "http://public.example.test/x.png" },
              destroyed: false,
              destroy: (): void => {
                response.destroyed = true;
              },
            });
            setImmediate(() => request.emit("response", response));
          };
          return request as unknown as http.ClientRequest;
        }) as typeof https.request);

        try {
          await expect(
            resolveAttachment(
              { url: "https://media.example.test/x.png" },
              config({ allowPrivateMediaUrls: false }),
            ),
          ).rejects.toMatchObject({ code: "attachment_download_failed", status: 400 });
        } finally {
          requestSpy.mockRestore();
        }
      });
    });
  });

  describe("local files", () => {
    let workspace: string;
    let outside: string;

    beforeAll(async () => {
      workspace = await fsp.mkdtemp(path.join(os.tmpdir(), "opencode-api-ws-"));
      outside = await fsp.mkdtemp(path.join(os.tmpdir(), "opencode-api-outside-"));
      await fsp.writeFile(path.join(workspace, "image.png"), PNG_BUFFER);
      await fsp.writeFile(path.join(workspace, "notes.txt"), "hello");
      await fsp.writeFile(path.join(outside, "secret.txt"), "nope");
    });

    afterAll(async () => {
      await fsp.rm(workspace, { recursive: true, force: true });
      await fsp.rm(outside, { recursive: true, force: true });
    });

    it("is disabled by default", async () => {
      await expect(
        resolveAttachment({ path: path.join(workspace, "image.png") }, config({ allowedFileRoots: [workspace] })),
      ).rejects.toMatchObject({ code: "local_files_disabled" });
    });

    it("reads files inside an allowed root", async () => {
      const attachment = await resolveAttachment(
        { path: path.join(workspace, "image.png") },
        config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
      );
      expect(attachment.mime).toBe("image/png");
      expect(attachment.name).toBe("image.png");
    });

    // A root that is itself a link (a junction on Windows, a directory symlink
    // elsewhere, and an 8.3 short name on a CI runner) resolves to a different
    // string than a file below it, so the roots have to be canonicalised before
    // the containment check or every file under a legitimate root is rejected.
    it("accepts a file below a root that is itself a directory link", async (ctx) => {
      const target = await fsp.mkdtemp(path.join(os.tmpdir(), "opencode-api-link-target-"));
      const link = `${target}-link`;
      try {
        await fsp.symlink(target, link, process.platform === "win32" ? "junction" : "dir");
      } catch (error) {
        await fsp.rm(target, { recursive: true, force: true });
        const code = (error as NodeJS.ErrnoException).code;
        // Creating a link needs a privilege this environment may not grant; the
        // containment check itself is still covered by the other local-file tests.
        if (code === "EPERM" || code === "EACCES" || code === "ENOTSUP") {
          ctx.skip();
          return;
        }
        throw error;
      }
      try {
        await fsp.writeFile(path.join(target, "image.png"), PNG_BUFFER);
        const attachment = await resolveAttachment(
          { path: path.join(link, "image.png") },
          config({ allowLocalFiles: true, allowedFileRoots: [link] }),
        );
        expect(attachment.mime).toBe("image/png");
      } finally {
        await fsp.rm(link, { recursive: true, force: true });
        await fsp.rm(target, { recursive: true, force: true });
      }
    });

    it("re-checks the size while reading, through the open handle (SEC-05)", async () => {
      // The cap must be enforced against the handle the code really reads from:
      // the read goes through `handle.read()` in bounded chunks, so spying on
      // `fsp.readFile`/`handle.readFile` intercepts nothing.
      const cap = PNG_BUFFER.byteLength + 16;
      const handle = {
        stat: vi.fn().mockResolvedValue({ isFile: () => true, size: PNG_BUFFER.byteLength, dev: 7, ino: 8 }),
        // A file that grew past the cap after the `stat`: the first bounded read
        // already exceeds it.
        read: vi.fn().mockImplementation((chunk: Buffer, _offset: number, length: number) =>
          Promise.resolve({ bytesRead: length, buffer: chunk }),
        ),
        readFile: vi.fn(),
        close: vi.fn().mockResolvedValue(undefined),
      };
      const openSpy = vi.spyOn(fsp, "open").mockResolvedValue(handle as unknown as FileHandle);
      // On Windows the pre-open `lstat()` identity must agree with the handle's.
      const lstatSpy = vi.spyOn(fsp, "lstat").mockResolvedValue({
        isSymbolicLink: () => false,
        dev: 7,
        ino: 8,
      } as unknown as Awaited<ReturnType<typeof fsp.lstat>>);

      try {
        await expect(
          resolveAttachment(
            { path: path.join(workspace, "image.png") },
            config({ allowLocalFiles: true, allowedFileRoots: [workspace], maxAttachmentBytes: cap }),
          ),
        ).rejects.toMatchObject({ code: "attachment_too_large" });

        expect(handle.read).toHaveBeenCalledTimes(1);
        expect(handle.readFile).not.toHaveBeenCalled();
        expect(handle.close).toHaveBeenCalledTimes(1);
      } finally {
        openSpy.mockRestore();
        lstatSpy.mockRestore();
      }
    });

    it("requests no allocation larger than the cap plus one chunk (SEC-05)", async () => {
      // A file that keeps growing: the read must never allocate more than
      // `min(64 KiB, limit + 1 - offset)` per iteration, so the whole file is not
      // materialised before the cap rejects it.
      const cap = 200_000;
      const requested: number[] = [];
      const handle = {
        stat: vi.fn().mockResolvedValue({ isFile: () => true, size: 1_000, dev: 7, ino: 8 }),
        read: vi.fn().mockImplementation((chunk: Buffer, _offset: number, length: number) => {
          requested.push(length);
          return Promise.resolve({ bytesRead: length, buffer: chunk });
        }),
        close: vi.fn().mockResolvedValue(undefined),
      };
      const openSpy = vi.spyOn(fsp, "open").mockResolvedValue(handle as unknown as FileHandle);
      const lstatSpy = vi.spyOn(fsp, "lstat").mockResolvedValue({
        isSymbolicLink: () => false,
        dev: 7,
        ino: 8,
      } as unknown as Awaited<ReturnType<typeof fsp.lstat>>);

      try {
        await expect(
          resolveAttachment(
            { path: path.join(workspace, "image.png") },
            config({ allowLocalFiles: true, allowedFileRoots: [workspace], maxAttachmentBytes: cap }),
          ),
        ).rejects.toMatchObject({ code: "attachment_too_large" });

        // Several bounded chunks were read instead of one unbounded materialisation.
        expect(requested.length).toBeGreaterThan(1);
        expect(Math.max(...requested)).toBeLessThanOrEqual(64 * 1024);
        expect(requested.reduce((total, size) => total + size, 0)).toBeLessThanOrEqual(cap + 64 * 1024);
      } finally {
        openSpy.mockRestore();
        lstatSpy.mockRestore();
      }
    });

    it("refuses files outside the allowed roots", async () => {
      await expect(
        resolveAttachment(
          { path: path.join(outside, "secret.txt") },
          config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
        ),
      ).rejects.toMatchObject({ code: "attachment_path_forbidden" });
    });

    it("refuses missing files", async () => {
      await expect(
        resolveAttachment(
          { path: path.join(workspace, "missing.png") },
          config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
        ),
      ).rejects.toMatchObject({ code: "attachment_not_found" });
    });

    it("maps a file that vanishes before the open to 400 attachment_not_found", async () => {
      const missing = Object.assign(new Error("ENOENT: no such file or directory"), { code: "ENOENT" });
      const openSpy = vi.spyOn(fsp, "open").mockRejectedValue(missing);

      await expect(
        resolveAttachment(
          { path: path.join(workspace, "image.png") },
          config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
        ),
      ).rejects.toMatchObject({ code: "attachment_not_found", status: 400 });

      expect(openSpy).toHaveBeenCalledTimes(1);
      openSpy.mockRestore();
    });

    it("maps an unreadable file to 400 invalid_attachment instead of a 500", async () => {
      const denied = Object.assign(new Error("EACCES: permission denied"), { code: "EACCES" });
      const openSpy = vi.spyOn(fsp, "open").mockRejectedValue(denied);

      await expect(
        resolveAttachment(
          { path: path.join(workspace, "image.png") },
          config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
        ),
      ).rejects.toMatchObject({
        code: "invalid_attachment",
        status: 400,
        message: expect.stringContaining("not readable"),
      });

      openSpy.mockRestore();
    });

    it.skipIf(!canEnforceFileModes)(
      "returns 400 invalid_attachment (not 500) for a mode-000 file inside the root",
      async () => {
        const locked = path.join(workspace, "locked.png");
        await fsp.writeFile(locked, PNG_BUFFER);
        await fsp.chmod(locked, 0o000);
        try {
          await expect(
            resolveAttachment(
              { path: locked },
              config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
            ),
          ).rejects.toMatchObject({ code: "invalid_attachment", status: 400 });
        } finally {
          await fsp.chmod(locked, 0o600);
          await fsp.rm(locked, { force: true });
        }
      },
    );

    it.skipIf(process.platform === "win32")(
      "reads through exactly one handle opened with O_NOFOLLOW",
      async () => {
        const openSpy = vi.spyOn(fsp, "open");
        const target = path.join(workspace, "image.png");

        const attachment = await resolveAttachment(
          { path: target },
          config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
        );

        expect(attachment.mime).toBe("image/png");
        expect(openSpy).toHaveBeenCalledTimes(1);
        const [openedPath, flags] = openSpy.mock.calls[0] ?? [];
        // The read must target the path that passed the roots check, and the
        // final component must not be followed if it was swapped for a symlink.
        expect(openedPath).toBe(await fsp.realpath(target));
        expect(typeof flags).toBe("number");
        expect((flags as number) & fsConstants.O_NOFOLLOW).toBe(fsConstants.O_NOFOLLOW);
        openSpy.mockRestore();
      },
    );

    it.skipIf(process.platform === "win32")(
      "refuses a symlink that resolves outside the allowed roots",
      async () => {
        const link = path.join(workspace, "escape.txt");
        await fsp.symlink(path.join(outside, "secret.txt"), link);
        try {
          await expect(
            resolveAttachment(
              { path: link },
              config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
            ),
          ).rejects.toMatchObject({ code: "attachment_path_forbidden" });
        } finally {
          await fsp.rm(link, { force: true });
        }
      },
    );

    it.skipIf(process.platform !== "win32")(
      "refuses a symlink or junction final component on Windows (A11)",
      async () => {
        // Windows has no `O_NOFOLLOW`; the adapter rejects a reparse point from
        // `lstat()` immediately before opening the file.
        const lstatSpy = vi.spyOn(fsp, "lstat").mockResolvedValue({
          isSymbolicLink: () => true,
          dev: 1,
          ino: 2,
        } as unknown as Awaited<ReturnType<typeof fsp.lstat>>);

        try {
          await expect(
            resolveAttachment(
              { path: path.join(workspace, "image.png") },
              config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
            ),
          ).rejects.toMatchObject({ code: "invalid_attachment", status: 400 });
        } finally {
          lstatSpy.mockRestore();
        }
      },
    );

    it.skipIf(process.platform !== "win32")(
      "refuses a file whose identity changed between the check and the open (A11)",
      async () => {
        // A different `dev`/`ino` than the handle reports means the path was
        // re-pointed after the pre-open check; the read must be refused.
        const lstatSpy = vi.spyOn(fsp, "lstat").mockResolvedValue({
          isSymbolicLink: () => false,
          dev: -1,
          ino: -1,
        } as unknown as Awaited<ReturnType<typeof fsp.lstat>>);

        try {
          await expect(
            resolveAttachment(
              { path: path.join(workspace, "image.png") },
              config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
            ),
          ).rejects.toMatchObject({ code: "invalid_attachment", status: 400 });
        } finally {
          lstatSpy.mockRestore();
        }
      },
    );

    it.skipIf(process.platform === "win32")(
      "pins the residual hard-link risk: a link inside the root exposes outside content",
      async () => {
        // `realpath` and `O_NOFOLLOW` cannot see hard links: the same inode is
        // reachable from both directories, so containment is a path property.
        // This test pins the documented residual risk (see the module comment in
        // src/media/resolve.ts) so a future mitigation is a deliberate change.
        const link = path.join(workspace, "hardlink.txt");
        await fsp.link(path.join(outside, "secret.txt"), link);
        try {
          const attachment = await resolveAttachment(
            { path: link },
            config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
          );
          expect(Buffer.from(attachment.data, "base64").toString("utf8")).toBe("nope");
        } finally {
          await fsp.rm(link, { force: true });
        }
      },
    );
  });
});

describe("host and path guards", () => {
  it("detects private hosts", () => {
    expect(isPrivateHost("localhost")).toBe(true);
    expect(isPrivateHost("127.0.0.1")).toBe(true);
    expect(isPrivateHost("10.1.2.3")).toBe(true);
    expect(isPrivateHost("192.168.0.1")).toBe(true);
    expect(isPrivateHost("172.20.0.1")).toBe(true);
    expect(isPrivateHost("169.254.1.1")).toBe(true);
    expect(isPrivateHost("::1")).toBe(true);
    expect(isPrivateHost("api.openai.com")).toBe(false);
    expect(isPrivateHost("8.8.8.8")).toBe(false);
  });

  it("normalises non-canonical IPv6 spellings before classifying (A14)", () => {
    // `new URL()` happens to canonicalise these today, but the exported helper
    // must not depend on its caller.
    expect(isPrivateHost("0:0:0:0:0:ffff:7f00:1")).toBe(true);
    expect(isPrivateHost("::FFFF:127.0.0.1")).toBe(true);
    expect(isPrivateHost("0:0:0:0:0:ffff:7f00:1".toUpperCase())).toBe(true);
    expect(isPrivateHost("0:0:0:0:0:0:0:1")).toBe(true);
    expect(isPrivateHost("fe80:0:0:0:0:0:0:1")).toBe(true);
    // Public addresses must stay public in any spelling.
    expect(isPrivateHost("0:0:0:0:0:ffff:808:808")).toBe(false);
    expect(isPrivateHost("2001:0db8:0:0:0:0:0:1")).toBe(false);
  });

  it("normalises non-canonical IPv4 spellings and transport mechanisms (M-01)", () => {
    // The address parser used to run on the un-stripped name and only accepted a
    // decimal dotted quad, so these classified public.
    expect(isPrivateHost("127.0.0.1.")).toBe(true);
    expect(isPrivateHost("10.0.0.1.")).toBe(true);
    expect(isPrivateHost("0177.0.0.1")).toBe(true);
    expect(isPrivateHost("0x7f.0.0.1")).toBe(true);
    expect(isPrivateHost("2130706433")).toBe(true);
    expect(isPrivateHost("127.1")).toBe(true);
    expect(isPrivateHost("0")).toBe(true);
    expect(isPrivateHost("8.8.8.8.")).toBe(false);

    // The absolute form of a DNS name may carry more than one trailing dot, and
    // the WHATWG parser preserves the spelling: stripping exactly one let
    // `localhost..` past every name-based rule.
    expect(isPrivateHost("localhost..")).toBe(true);
    expect(isPrivateHost("printer.local...")).toBe(true);
    expect(isPrivateHost("db.internal..")).toBe(true);
    expect(isPrivateHost("127.0.0.1..")).toBe(true);
    expect(isPrivateHost("api.openai.com..")).toBe(false);

    // IPv6 is classified from the expanded groups, not a textual prefix.
    expect(isPrivateHost("fd00::1")).toBe(true);
    expect(isPrivateHost("fe80::1")).toBe(true);
    expect(isPrivateHost("fec0::1")).toBe(true);
    expect(isPrivateHost("ff02::1")).toBe(true);
    expect(isPrivateHost("64:ff9b::7f00:1")).toBe(true);
    expect(isPrivateHost("2002:7f00:1::")).toBe(true);
    expect(isPrivateHost("2001:0:4136:e378:8000:63bf:5601:5601")).toBe(true);
    expect(isPrivateHost("2001:db8:0:0:0:5efe:127.0.0.1")).toBe(true);
    // `fd0::1` is `0fd0::1`, which is *not* in fc00::/7: the leading zero is
    // part of the value, so it must stay public.
    expect(isPrivateHost("0fd0::1")).toBe(false);
    expect(isPrivateHost("2606:4700::1111")).toBe(false);
  });

  it("checks path containment", () => {
    const roots = [path.join(os.tmpdir(), "root")];
    expect(isWithinRoots(path.join(roots[0] as string, "a", "b.png"), roots)).toBe(true);
    expect(isWithinRoots(roots[0] as string, roots)).toBe(true);
    expect(isWithinRoots(path.join(roots[0] as string, "..", "escape.png"), roots)).toBe(false);
    expect(isWithinRoots(path.join(os.tmpdir(), "other", "x.png"), roots)).toBe(false);
  });

  it("accepts a dot-prefixed child directory but not a traversal (SEC-08)", () => {
    const roots = [path.join(os.tmpdir(), "root")];
    const root = roots[0] as string;

    // `..foo` is a legal directory name; only `..` (or `../`) escapes the root.
    expect(isWithinRoots(path.join(root, "..foo", "x.png"), roots)).toBe(true);
    expect(isWithinRoots(path.join(root, "..cache", "nested", "x.png"), roots)).toBe(true);
    expect(isWithinRoots("/root/..foo/x.png", ["/root"])).toBe(true);

    expect(isWithinRoots(path.join(root, "..", "evil.png"), roots)).toBe(false);
    expect(isWithinRoots(`${root}${path.sep}..${path.sep}evil.png`, roots)).toBe(false);
    // A sibling whose name merely starts with the root's name stays outside.
    expect(isWithinRoots(path.join(os.tmpdir(), "rootEvil", "x.png"), roots)).toBe(false);
  });
});

describe("batch media resolution abort (P-10)", () => {
  it("refuses inline sources for an already-aborted batch caller", async () => {
    // `resolveAttachments()` aborted its own download controller for an
    // already-aborted caller, but the base64 and data-URI branches are resolved
    // synchronously and never consulted it: a disconnected caller still had both
    // payloads decoded and charged to the request budget, unlike the
    // single-source path that refuses them up front.
    await expect(
      resolveAttachments(
        [{ base64: PNG_BASE64 }, { dataUri: `data:image/png;base64,${PNG_BASE64}` }],
        config(),
        { signal: AbortSignal.abort() },
      ),
    ).rejects.toMatchObject({ code: "attachment_download_failed", status: 400 });
  });
});