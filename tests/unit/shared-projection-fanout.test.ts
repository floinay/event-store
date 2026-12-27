import { describe, expect, it, vi } from "vitest";
import {
  SharedProjectionFanout,
  SharedProjectionTargetError,
  ProjectionGenerationError,
  ProjectionRetentionError,
  type SharedProjectionTarget,
  type ConsumedRecord,
  type ProjectionIdentity,
  type ProjectionRecordResult,
} from "@event-store/projection-runtime";
import type { PoolClient } from "pg";
import { inventoryFixture } from "../../examples/inventory/src/fixture.js";

const event = inventoryFixture()[0]!;
const signal = new AbortController().signal;
const unused = async () => undefined;
const record: ConsumedRecord = {
  topic: "synthetic",
  partition: 0,
  offset: 0n,
  key: "",
  value: "",
  headers: {},
};

function target(name: string, starting: bigint | undefined = undefined) {
  const projectionIdentity: ProjectionIdentity = { name, generationId: "gen" };
  let offset: bigint | undefined = starting;
  let fail = false;
  const writes = vi.fn();
  const apply = vi.fn(async () => {
    if (fail) {
      fail = false;
      throw new Error("transient");
    }
    writes();
  });
  const t: SharedProjectionTarget = {
    runner: {
      projectionIdentity,
      async process(record, handler, options): Promise<ProjectionRecordResult> {
        if (options?.requireActiveGeneration !== true)
          throw new Error("unfenced");
        if (offset !== undefined && record.offset < offset) return "duplicate";
        await handler({} as PoolClient, event, signal);
        offset = record.offset + 1n;
        return "processed";
      },
    },
    checkpoint: {
      projectionIdentity,
      assertGeneration: vi.fn(async () => undefined),
      nextOffset: async () => offset,
      ensureAtLowWatermark: async (_t, _p, low, options) => {
        if (
          offset === undefined &&
          options?.requireReplayBeginning &&
          low !== 0n
        )
          throw new ProjectionRetentionError("truncated source");
        if (offset !== undefined && offset < low)
          throw new ProjectionRetentionError("expired checkpoint");
        return offset ?? (offset = low);
      },
    },
    apply,
  };
  return {
    t,
    writes,
    failOnce() {
      fail = true;
    },
    offset: () => offset,
  };
}

describe("shared projection fanout", () => {
  it("returns the minimum durable position and retries a partially committed record without duplicate effects", async () => {
    const first = target("first");
    const second = target("second");
    const bind = vi.fn(async () => undefined);
    const fanout = new SharedProjectionFanout(
      { name: "delivery", generationId: "gen" },
      [first.t, second.t],
      bind,
    );
    expect(await fanout.ensureAtLowWatermark(record.topic, 0, 0n)).toBe(0n);
    second.failOnce();
    await expect(fanout.process(record, unused)).rejects.toBeInstanceOf(
      SharedProjectionTargetError,
    );
    expect(first.offset()).toBe(1n);
    expect(second.offset()).toBe(0n);
    expect(await fanout.nextOffset(record.topic, 0)).toBe(0n);
    await expect(fanout.process(record, unused)).resolves.toBe("processed");
    expect(first.writes).toHaveBeenCalledTimes(1);
    expect(second.writes).toHaveBeenCalledTimes(1);
    expect(await fanout.nextOffset(record.topic, 0)).toBe(1n);
    await expect(fanout.process(record, unused)).resolves.toBe("duplicate");
    expect(bind).toHaveBeenCalledTimes(2);
  });
  it("rejects truncation, replay mode and duplicate identities", async () => {
    const first = target("first");
    const second = target("second", 7n);
    const identity = { name: "group", generationId: "gen" };
    expect(
      () =>
        new SharedProjectionFanout(
          identity,
          [first.t, first.t],
          async () => undefined,
        ),
    ).toThrow("unique");
    const fanout = new SharedProjectionFanout(
      identity,
      [first.t, second.t],
      async () => undefined,
    );
    await expect(
      fanout.ensureAtLowWatermark(record.topic, 0, 5n),
    ).rejects.toBeInstanceOf(ProjectionRetentionError);
    await expect(fanout.assertGeneration("building")).rejects.toBeInstanceOf(
      ProjectionGenerationError,
    );
    await expect(
      fanout.processBatch([record], unused, {}),
    ).rejects.toBeInstanceOf(ProjectionGenerationError);
  });
});
