import { describe, expect, it } from "vitest";
import {
  collectBounded,
  createMediaBudget,
  resolveAttachments,
} from "../src/media/resolve.js";
import { testConfig } from "./helpers/context.js";
import { ApiError } from "../src/errors.js";

const tooLarge = (): ApiError => new ApiError(400, "invalid_request_error", "too large");

async function* chunks(...values: Buffer[]): AsyncGenerator<Buffer> {
  for (const value of values) yield value;
}

describe("round 10 media regressions", () => {
  it("B-02 preserves bytes already written into the expected-size target when a source grows", async () => {
    const first = Buffer.alloc(100, 0x41);
    const second = Buffer.alloc(50, 0x42);
    const result = await collectBounded(
      chunks(first, second),
      1_000,
      tooLarge,
      undefined,
      100,
    );
    expect(result.byteLength).toBe(150);
    expect(result.subarray(0, 100)).toEqual(first);
    expect(result.subarray(100)).toEqual(second);
  });

  it("B-02 counts carried target bytes toward the hard cap", async () => {
    const first = Buffer.alloc(100, 0x41);
    const second = Buffer.alloc(50, 0x42);
    await expect(
      collectBounded(
        chunks(first, second),
        120,
        tooLarge,
        undefined,
        100,
      ),
    ).rejects.toThrow("too large");
  });

  it("B-13 reconsiders count-blocked attachments after a sibling releases its slot", async () => {
    const config = testConfig({ maxAttachmentBytes: 100, maxAttachments: 2 });
    const uri = (bytes: number): string =>
      `data:application/octet-stream;base64,${Buffer.alloc(bytes, 0x41).toString("base64")}`;
    const budget = createMediaBudget({ maxCount: 2, maxBytes: 100 });
    const result = await resolveAttachments(
      [
        { dataUri: uri(80), name: "eighty" },
        { dataUri: uri(30), name: "thirty" },
        { dataUri: uri(15), name: "fifteen" },
      ],
      config,
      { budget },
    );
    expect(result.attachments.map((attachment) => attachment.size)).toEqual([80, 15]);
    expect(result.omitted).toEqual([{ index: 1, reason: "bytes", name: "thirty" }]);
    expect(budget.usedCount).toBe(2);
    expect(budget.usedBytes).toBe(95);
  });
});
