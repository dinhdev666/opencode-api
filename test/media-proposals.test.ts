/**
 * Regression tests for the accepted media findings (M1, M2, M3, M4, M6).
 *
 * Every test in this file fails against the unfixed `src/media/resolve.ts`. The
 * upstream is fully scripted through `createTestContext`, so no live OpenCode
 * server is needed; the only socket is a loopback fixture that serves one PNG.
 */
import { execFileSync } from "node:child_process";
import fsp from "node:fs/promises";
import http from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { loadConfig, resetConfigCache, type Config } from "../src/config.js";
import { ApiError } from "../src/errors.js";
import {
  createMediaBudget,
  resolveAttachment,
  resolveAttachments,
  setMediaLogger,
  type MediaSource,
} from "../src/media/resolve.js";
import { buildServer } from "../src/server.js";
import type { InternalRequest } from "../src/types/internal.js";
import { createTestContext } from "./helpers/context.js";

/** 1x1 transparent PNG. */
const PNG_BASE64 =
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
const PNG_BUFFER = Buffer.from(PNG_BASE64, "base64");

const AUTH = { authorization: "Bearer test-key" };

/** Loopback fixture servers left open by a test. */
const servers: http.Server[] = [];

afterEach(() => {
  vi.restoreAllMocks();
  setMediaLogger(undefined);
});

afterAll(async () => {
  while (servers.length > 0) {
    const server = servers.pop();
    if (server) await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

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

/** Serve one PNG on loopback and return its base URL. */
async function servePng(): Promise<string> {
  const server = http.createServer((request, response) => {
    if (request.url === "/a.png") {
      response.writeHead(200, { "content-type": "image/png", "content-length": String(PNG_BUFFER.byteLength) });
      response.end(PNG_BUFFER);
      return;
    }
    response.writeHead(404, { "content-type": "text/plain" });
    response.end("not found");
  });
  servers.push(server);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

/** Resolve a source and return the `ApiError` it rejected with. */
async function mediaFailure(source: MediaSource, options: Config): Promise<ApiError> {
  try {
    await resolveAttachment(source, options);
  } catch (error) {
    if (error instanceof ApiError) return error;
    throw error;
  }
  throw new Error("expected the media resolution to fail");
}

/** A base64 source of exactly `bytes` decoded bytes. */
function sizedSource(bytes: number): MediaSource {
  return { base64: Buffer.alloc(bytes, "A").toString("base64"), mime: "text/plain" };
}

describe("M1: a non-regular local file is rejected before open()", () => {
  let workspace: string;

  beforeAll(async () => {
    workspace = await fsp.mkdtemp(path.join(os.tmpdir(), "opencode-api-media-m1-"));
    await fsp.writeFile(path.join(workspace, "image.png"), PNG_BUFFER);
  });

  afterAll(async () => {
    await fsp.rm(workspace, { recursive: true, force: true });
  });

  it.skipIf(process.platform === "win32")("refuses a FIFO without opening it", async () => {
    const fifo = path.join(workspace, "pipe");
    execFileSync("mkfifo", [fifo]);
    // `open()` on a FIFO blocks the libuv threadpool until a writer appears, so
    // the spy refuses the open outright: the assertion is that it is never called.
    const openSpy = vi.spyOn(fsp, "open").mockRejectedValue(
      Object.assign(new Error("ENXIO: no such device or address"), { code: "ENXIO" }),
    );

    try {
      const error = await mediaFailure(
        { path: fifo },
        config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
      );

      expect(error.code).toBe("invalid_attachment");
      expect(error.status).toBe(400);
      expect(openSpy).not.toHaveBeenCalled();
      // The transport detail stays server-side (SEC-02).
      expect(error.message).not.toContain("ENXIO");
    } finally {
      openSpy.mockRestore();
      await fsp.rm(fifo, { force: true });
    }
  });

  it("still reads a regular file inside the root", async () => {
    const attachment = await resolveAttachment(
      { path: path.join(workspace, "image.png") },
      config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
    );

    expect(attachment.mime).toBe("image/png");
    expect(attachment.size).toBe(PNG_BUFFER.byteLength);
  });
});

describe("M2: the encoded-length bound ignores whitespace", () => {
  it("accepts a MIME-wrapped payload that decodes within the cap", async () => {
    const limit = 1024;
    const encoded = Buffer.alloc(limit, "A").toString("base64");
    const wrapped = encoded.match(/.{1,76}/g)?.join("\r\n") ?? "";
    const maxEncoded = Math.ceil((limit * 4) / 3) + 4;

    // The raw length is over the bound while the payload itself is not: this is
    // the ~1.4 % window the fix reclaims.
    expect(wrapped.length).toBeGreaterThan(maxEncoded);
    expect(wrapped.replace(/\s+/g, "").length).toBeLessThanOrEqual(maxEncoded);

    const fromBase64 = await resolveAttachment(
      { base64: wrapped, mime: "text/plain" },
      config({ maxAttachmentBytes: limit }),
    );
    expect(fromBase64.size).toBe(limit);

    const fromDataUri = await resolveAttachment(
      { dataUri: `data:text/plain;base64,${wrapped}` },
      config({ maxAttachmentBytes: limit }),
    );
    expect(fromDataUri.size).toBe(limit);
  });

  it("still refuses a payload that cannot fit even without whitespace", async () => {
    const limit = 64;
    const maxEncoded = Math.ceil((limit * 4) / 3) + 4;
    const payload = "A".repeat(maxEncoded + 1);

    await expect(
      resolveAttachment({ base64: payload, mime: "text/plain" }, config({ maxAttachmentBytes: limit })),
    ).rejects.toMatchObject({ code: "attachment_too_large", status: 400 });
  });
});

describe("M3: a count slot is released when byte admission fails", () => {
  it("keeps the third source admissible after the second is dropped for bytes", async () => {
    const budget = createMediaBudget({ maxCount: 2, maxBytes: 1000 });
    const result = await resolveAttachments(
      [sizedSource(900), sizedSource(900), sizedSource(50)],
      config({ maxAttachmentBytes: 1000 }),
      { budget, concurrency: 1 },
    );

    expect(result.attachments.map((attachment) => attachment.size)).toEqual([900, 50]);
    expect(result.omitted).toEqual([{ index: 1, reason: "bytes" }]);
    expect(budget.usedCount).toBe(2);
    expect(budget.usedBytes).toBe(950);
  });
});

describe("M4: an empty file_data does not shadow a file_url", () => {
  it("resolves the URL when the base64 payload is empty", async () => {
    const base = await servePng();

    const attachment = await resolveAttachment(
      { base64: "", url: `${base}/a.png` },
      config({ allowRemoteMediaUrls: true, allowPrivateMediaUrls: true }),
    );

    expect(attachment.mime).toBe("image/png");
    expect(attachment.data).toBe(PNG_BASE64);
  });

  it("accepts an input_file with an empty file_data through /v1/responses", async () => {
    const base = await servePng();
    let captured: InternalRequest | undefined;
    const ctx = createTestContext({
      config: { allowRemoteMediaUrls: true, allowPrivateMediaUrls: true },
      onRun: (request) => (captured = request),
    });
    const app = await buildServer(ctx);

    try {
      const response = await app.inject({
        method: "POST",
        url: "/v1/responses",
        headers: AUTH,
        payload: {
          model: "opencode/deepseek-v4.1-flash-free",
          input: [
            {
              role: "user",
              content: [
                { type: "input_text", text: "what is in this image?" },
                { type: "input_file", file_data: "", file_url: `${base}/a.png` },
              ],
            },
          ],
        },
      });

      expect(response.statusCode).toBe(200);
      expect(captured?.messages[0]?.attachments?.map((attachment) => attachment.mime)).toEqual(["image/png"]);
    } finally {
      await app.close();
    }
  });
});

describe("M6: ENXIO and ENODEV map to the 400 path", () => {
  let workspace: string;

  beforeAll(async () => {
    workspace = await fsp.mkdtemp(path.join(os.tmpdir(), "opencode-api-media-m6-"));
    await fsp.writeFile(path.join(workspace, "image.png"), PNG_BUFFER);
  });

  afterAll(async () => {
    await fsp.rm(workspace, { recursive: true, force: true });
  });

  it.each(["ENXIO", "ENODEV"])("maps %s from a non-regular file to 400 invalid_attachment", async (code) => {
    const openSpy = vi
      .spyOn(fsp, "open")
      .mockRejectedValue(Object.assign(new Error(`${code}: no such device or address`), { code }));

    try {
      const error = await mediaFailure(
        { path: path.join(workspace, "image.png") },
        config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
      );

      expect(error.code).toBe("invalid_attachment");
      expect(error.status).toBe(400);
      // The errno is transport detail: it never reaches the caller.
      expect(error.message).not.toContain(code);
    } finally {
      openSpy.mockRestore();
    }
  });
});