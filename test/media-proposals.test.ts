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
  isPrivateHost,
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
    // Routed on the path only: a test may add a query string, which the URL
    // parser keeps in `request.url`.
    if (new URL(request.url ?? "/", "http://127.0.0.1").pathname === "/a.png") {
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
async function mediaFailure(
  source: MediaSource,
  options: Config,
  resolveOptions: { signal?: AbortSignal } = {},
): Promise<ApiError> {
  try {
    await resolveAttachment(source, options, resolveOptions);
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

  it("counts an attachment the request budget dropped (P-25)", async () => {
    // `onOmit` was documented as the "logging / metrics hook" but nothing in
    // `src/` passed it, so a caller whose media was silently dropped by the caps
    // had no signal in `/metrics` — only the prompt note the model reads.
    const base = await servePng();
    const ctx = createTestContext({
      config: {
        metricsEnabled: true,
        allowRemoteMediaUrls: true,
        allowPrivateMediaUrls: true,
        maxAttachments: 1,
      },
    });
    const app = await buildServer(ctx);

    try {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: {
          model: "opencode/deepseek-v4.1-flash-free",
          messages: [
            {
              role: "user",
              content: [
                { type: "text", text: "compare these" },
                { type: "image_url", image_url: { url: `${base}/a.png` } },
                { type: "image_url", image_url: { url: `${base}/a.png?second=1` } },
              ],
            },
          ],
        },
      });

      expect(response.statusCode).toBe(200);
      const metrics = await ctx.metrics.registry.metrics();
      expect(metrics).toContain('opencode_api_attachment_omissions_total{reason="count"} 1');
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

describe("P15: the private-host guard normalises a zone suffix, an unparsed literal and an absolute name", () => {
  it("strips an IPv6 zone identifier before classifying", () => {
    // `net.isIP()` rejects `%zone`, so those literals used to fall through as
    // public even though the address they qualify is loopback or link-local.
    expect(isPrivateHost("::ffff:127.0.0.1%en0")).toBe(true);
    expect(isPrivateHost("fe80::1%eth0")).toBe(true);
    // The `%25` spelling a caller may hand over undecoded is the same suffix.
    expect(isPrivateHost("::ffff:127.0.0.1%25en0")).toBe(true);
    expect(isPrivateHost("[fe80::1%eth0]")).toBe(true);
    // A zone selects an interface, never a different host: a public literal
    // stays public with or without one.
    expect(isPrivateHost("2001:db8::1%en0")).toBe(false);
  });

  it("classifies a colon-containing host that net.isIP rejects as private", () => {
    // A hostname cannot contain a colon; one that does and is not an address is
    // unclassifiable, so it is refused rather than allowed through.
    expect(isPrivateHost("127.0.0.1:8080")).toBe(true);
    expect(isPrivateHost("::ffff:127.0.0.1:80")).toBe(true);
    expect(isPrivateHost("evil:host")).toBe(true);
  });

  it("classifies the embedded last 32 bits of an IPv6 literal", () => {
    // An IPv4-compatible form (`::7f00:1`) and a fully written mapped form carry
    // a private IPv4 address the 16-bit prefix checks alone did not catch.
    expect(isPrivateHost("::7f00:1")).toBe(true);
    expect(isPrivateHost("::a00:1")).toBe(true);
    expect(isPrivateHost("::ffff:a9fe:a9fe")).toBe(true);
    expect(isPrivateHost("0:0:0:0:0:ffff:a9fe:a9fe")).toBe(true);
    // A public IPv4 address stays public in the same encodings.
    expect(isPrivateHost("::ffff:808:808")).toBe(false);
    expect(isPrivateHost("::808:808")).toBe(false);
  });

  it("strips exactly one trailing dot before the name lookup", () => {
    expect(isPrivateHost("localhost.")).toBe(true);
    expect(isPrivateHost("metadata.google.internal.")).toBe(true);
    expect(isPrivateHost("api.local.")).toBe(true);
    // A public name stays public in its absolute form too.
    expect(isPrivateHost("api.openai.com.")).toBe(false);
    // Only one dot is removed: `..` is not a name.
    expect(isPrivateHost("..")).toBe(false);
  });

  it("keeps every previously public control case public", () => {
    for (const host of ["8.8.8.8", "93.184.216.34", "api.openai.com", "2001:0db8:0:0:0:0:0:1", "0:0:0:0:0:ffff:808:808"]) {
      expect(isPrivateHost(host), host).toBe(false);
    }
    for (const host of ["localhost", "127.0.0.1", "10.1.2.3", "::1", "fd00::1", "169.254.169.254"]) {
      expect(isPrivateHost(host), host).toBe(true);
    }
  });
});

describe("P16: a remote attachment origin drops credentials and the query string", () => {
  it("stores host plus pathname only", async () => {
    const base = await servePng();
    const authority = new URL(base).host;

    const attachment = await resolveAttachment(
      // A credential in the userinfo and a signed token in the query: neither is
      // sent by `requestMedia()`, so neither may be retained.
      { url: `http://user:sekret@${authority}/a.png?token=s3cret#frag` },
      config({ allowRemoteMediaUrls: true, allowPrivateMediaUrls: true }),
    );

    expect(attachment.origin).toBe(`${authority}/a.png`);
    expect(attachment.origin).not.toContain("sekret");
    expect(attachment.origin).not.toContain("user:");
    expect(attachment.origin).not.toContain("token");
  });

  it("keeps the reader-visible origin policy through /v1/chat/completions", async () => {
    const base = await servePng();
    const authority = new URL(base).host;
    const captured: InternalRequest[] = [];
    const ctx = createTestContext({
      config: { allowRemoteMediaUrls: true, allowPrivateMediaUrls: true },
      onRun: (request) => captured.push(request),
    });
    const app = await buildServer(ctx);

    try {
      const response = await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: AUTH,
        payload: {
          model: "opencode/deepseek-v4.1-flash-free",
          messages: [
            {
              role: "user",
              content: [
                { type: "text", text: "describe" },
                { type: "image_url", image_url: { url: `${base}/a.png?token=s3cret` } },
              ],
            },
          ],
        },
      });

      expect(response.statusCode).toBe(200);
      expect(captured[0]?.messages[0]?.attachments?.[0]?.origin).toBe(`${authority}/a.png`);
    } finally {
      await app.close();
    }
  });
});
describe("second media pass: limits, disclosure and abort", () => {
  it("treats a NaN budget as zero instead of switching the caps off", () => {
    // `Math.max(0, Math.trunc(NaN))` is NaN, and every comparison against NaN is
    // false: both caps silently admitted everything.
    const budget = createMediaBudget({ maxCount: Number.NaN, maxBytes: Number.NaN });
    expect(budget.claimSlot()).toBe(false);
    expect(budget.admit(1)).toBe(false);
  });

  it("still resolves with a NaN concurrency instead of dropping every source", async () => {
    // `Array.from({ length: NaN })` is `[]`, so the pool had zero workers and the
    // batch returned no attachments and no omissions.
    const result = await resolveAttachments([{ base64: PNG_BASE64 }], config(), { concurrency: Number.NaN });
    expect(result.attachments).toHaveLength(1);
    expect(result.omitted).toHaveLength(0);
  });

  it("does not echo the operator's allowed roots to the caller", async () => {
    const root = await fsp.mkdtemp(path.join(os.tmpdir(), "opencode-api-root-"));
    const outside = await fsp.mkdtemp(path.join(os.tmpdir(), "opencode-api-outside-"));
    try {
      await fsp.writeFile(path.join(outside, "secret.png"), PNG_BUFFER);
      const error = await mediaFailure(
        { path: path.join(outside, "secret.png") },
        config({ allowLocalFiles: true, allowedFileRoots: [root] }),
      );
      expect(error.code).toBe("attachment_path_forbidden");
      expect(error.message).not.toContain(root);
    } finally {
      await fsp.rm(root, { recursive: true, force: true });
      await fsp.rm(outside, { recursive: true, force: true });
    }
  });

  it("does not read a local file for an already-aborted caller", async () => {
    const workspace = await fsp.mkdtemp(path.join(os.tmpdir(), "opencode-api-ws-"));
    try {
      await fsp.writeFile(path.join(workspace, "image.png"), PNG_BUFFER);
      const error = await mediaFailure(
        { path: path.join(workspace, "image.png") },
        config({ allowLocalFiles: true, allowedFileRoots: [workspace] }),
        { signal: AbortSignal.abort() },
      );
      expect(error.code).toBe("attachment_download_failed");
    } finally {
      await fsp.rm(workspace, { recursive: true, force: true });
    }
  });
});
