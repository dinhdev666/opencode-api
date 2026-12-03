import http from "node:http";
import type { LookupAddress, LookupOptions } from "node:dns";
import dns from "node:dns/promises";
import { constants as fsConstants } from "node:fs";
import fsp from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import zlib from "node:zlib";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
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
  type MediaSource,
} from "../src/media/resolve.js";
import { extensionToMime, isAudio, isImage, isPdf, isTextual, isVideo, kindFromMime, sniffMime } from "../src/media/mime.js";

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

afterEach(() => {
  vi.restoreAllMocks();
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
    expect(extensionToMime(".unknown")).toBeUndefined();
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

  it("enforces the per-attachment size limit", async () => {
    await expect(
      resolveAttachment({ dataUri: `data:image/png;base64,${PNG_BASE64}` }, config({ maxAttachmentBytes: 10 })),
    ).rejects.toMatchObject({ code: "attachment_too_large" });
  });

  it("rejects a source with no payload", async () => {
    await expect(resolveAttachment({}, config())).rejects.toMatchObject({ code: "invalid_attachment" });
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
      expect(attachment.origin).toBe(`${baseUrl}/image.png`);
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

    it("reports a failed download", async () => {
      await expect(
        resolveAttachment({ url: `${baseUrl}/missing.png` }, config({ allowPrivateMediaUrls: true })),
      ).rejects.toMatchObject({ code: "attachment_download_failed" });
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

    it("blocks hostnames whose DNS answer turns private before the connection", async () => {
      const hitsBefore = hits;
      const lookup = vi
        .spyOn(dns, "lookup")
        .mockResolvedValueOnce([{ address: "93.184.216.34", family: 4 }] as unknown as LookupAddress)
        .mockResolvedValueOnce([{ address: "127.0.0.1", family: 4 }] as unknown as LookupAddress);

      await expect(
        resolveAttachment(
          { url: `${baseUrl.replace("127.0.0.1", "media.example.test")}/image.png` },
          config({ allowPrivateMediaUrls: false }),
        ),
      ).rejects.toMatchObject({ code: "private_media_blocked" });

      expect(lookup).toHaveBeenCalledTimes(2);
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
        .mockResolvedValue([{ address: "93.184.216.34", family: 4 }] as unknown as LookupAddress);

      const attachment = await resolveAttachment(
        { url: `http://media.example.test:${port}/image.png` },
        config({ allowPrivateMediaUrls: false }),
      );

      expect(attachment.mime).toBe("image/png");
      expect(attachment.size).toBe(PNG_BUFFER.byteLength);
      expect(attachment.origin).toBe(`http://media.example.test:${port}/image.png`);
      expect(lookup).toHaveBeenCalledTimes(2);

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
      // The socket target is the validated address, not a fresh resolution.
      expect(addresses).toEqual([{ address: "93.184.216.34", family: 4 }]);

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
        expect(result.attachments.map((attachment) => attachment.origin)).toEqual([
          `${baseUrl}/image.png?i=0`,
          `${baseUrl}/image.png?i=1`,
          `${baseUrl}/image.png?i=2`,
        ]);
        expect(result.omitted).toHaveLength(37);
        expect(result.omitted[0]).toEqual({ index: 3, reason: "count" });
        expect(result.omitted.every((entry) => entry.reason === "count")).toBe(true);
        // Nothing beyond the cap was ever dialled.
        expect(hits - before).toBe(3);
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

    it("re-checks the size after reading, through the open handle", async () => {
      // The post-read check must be asserted against the handle the code really
      // reads from: spying on `fsp.readFile` no longer intercepts anything once
      // the read goes through `fsp.open()`.
      const cap = PNG_BUFFER.byteLength + 16;
      const handle = {
        stat: vi.fn().mockResolvedValue({ isFile: () => true, size: PNG_BUFFER.byteLength, dev: 7, ino: 8 }),
        readFile: vi.fn().mockResolvedValue(Buffer.alloc(cap * 2, 7)),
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

        expect(handle.readFile).toHaveBeenCalledTimes(1);
        expect(handle.close).toHaveBeenCalledTimes(1);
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

  it("checks path containment", () => {
    const roots = [path.join(os.tmpdir(), "root")];
    expect(isWithinRoots(path.join(roots[0] as string, "a", "b.png"), roots)).toBe(true);
    expect(isWithinRoots(roots[0] as string, roots)).toBe(true);
    expect(isWithinRoots(path.join(roots[0] as string, "..", "escape.png"), roots)).toBe(false);
    expect(isWithinRoots(path.join(os.tmpdir(), "other", "x.png"), roots)).toBe(false);
  });
});