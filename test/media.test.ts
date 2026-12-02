import http from "node:http";
import type { LookupAddress, LookupOptions } from "node:dns";
import dns from "node:dns/promises";
import fsp from "node:fs/promises";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { loadConfig, resetConfigCache, type Config } from "../src/config.js";
import { ApiError } from "../src/errors.js";
import { buildDataUri, isPrivateHost, isWithinRoots, resolveAttachment } from "../src/media/resolve.js";
import { extensionToMime, isAudio, isImage, isPdf, isTextual, isVideo, kindFromMime, sniffMime } from "../src/media/mime.js";

/** 1x1 transparent PNG. */
const PNG_BASE64 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
const PNG_BUFFER = Buffer.from(PNG_BASE64, "base64");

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

  it("builds a data URI", () => {
    expect(buildDataUri({ data: "AAAA", mime: "image/png" })).toBe("data:image/png;base64,AAAA");
  });

  describe("remote URLs", () => {
    let server: http.Server;
    let baseUrl: string;
    let port = 0;
    /** Requests that actually reached the fixture server. */
    let hits = 0;

    beforeAll(async () => {
      server = http.createServer((request, response) => {
        hits += 1;
        if (request.url === "/image.png") {
          response.writeHead(200, { "content-type": "image/png" });
          response.end(PNG_BUFFER);
          return;
        }
        if (request.url === "/no-type") {
          response.writeHead(200);
          response.end(PNG_BUFFER);
          return;
        }
        if (request.url === "/big") {
          response.writeHead(200, { "content-type": "image/png" });
          response.end(Buffer.alloc(4096, 1));
          return;
        }
        if (request.url === "/slow") {
          // Never ends: only an abort (or the fetch timeout) can settle this.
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

    it("re-checks the size after reading, not only from stat", async () => {
      const cap = PNG_BUFFER.byteLength + 16;
      const readSpy = vi.spyOn(fsp, "readFile").mockResolvedValue(Buffer.alloc(cap * 2, 7) as never);
      await expect(
        resolveAttachment(
          { path: path.join(workspace, "image.png") },
          config({ allowLocalFiles: true, allowedFileRoots: [workspace], maxAttachmentBytes: cap }),
        ),
      ).rejects.toMatchObject({ code: "attachment_too_large" });
      expect(readSpy).toHaveBeenCalledTimes(1);
      readSpy.mockRestore();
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

  it("checks path containment", () => {
    const roots = [path.join(os.tmpdir(), "root")];
    expect(isWithinRoots(path.join(roots[0] as string, "a", "b.png"), roots)).toBe(true);
    expect(isWithinRoots(roots[0] as string, roots)).toBe(true);
    expect(isWithinRoots(path.join(roots[0] as string, "..", "escape.png"), roots)).toBe(false);
    expect(isWithinRoots(path.join(os.tmpdir(), "other", "x.png"), roots)).toBe(false);
  });
});