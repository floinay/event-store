import { describe, expect, it, vi } from "vitest";
import type { KafkaJS } from "@confluentinc/kafka-javascript";
import type { Pool } from "pg";
import {
  ProjectionCheckpointStore,
  ProjectionCrashError,
  ProjectionGapError,
  ProjectionGenerationError,
  ProjectionRebalanceError,
  ProjectionRetentionError,
  type ConsumedRecord,
} from "../../packages/projection-runtime/src/index.js";
import {
  replayBatchLimits,
  selectReplayBatch,
  tryReplayBatch,
} from "../../packages/projection-runtime/src/replay-batching.js";

function message(
  offset: number,
  key: Buffer | null = Buffer.from("k"),
  value: Buffer | null = Buffer.from(" v"),
): KafkaJS.KafkaMessage {
  return {
    key,
    value,
    offset: String(offset),
    timestamp: "0",
    attributes: 0,
    headers: {},
  };
}

const records: ConsumedRecord[] = [0n, 1n].map((offset) => ({
  topic: "replay",
  partition: 0,
  offset,
  key: "key",
  value: "value",
  headers: {},
}));

describe("Kafka replay batching", () => {
  it("selects only the contiguous prefix starting at the durable checkpoint", () => {
    const messages = [
      message(8),
      message(10),
      message(11),
      message(13),
      message(14),
    ];
    const limits = replayBatchLimits({ maxRecords: 8 });
    expect(selectReplayBatch(messages, 0, 9n, limits)).toEqual([]);
    expect(
      selectReplayBatch(messages, 1, 10n, limits).map((m) => m.offset),
    ).toEqual(["10", "11"]);
    expect(selectReplayBatch(messages, 3, 12n, limits)).toEqual([]);
  });

  it("enforces record and key/value byte limits and leaves malformed records to the individual path", () => {
    const messages = [
      message(0),
      message(1),
      message(2),
      message(3, null),
      message(4),
    ];
    expect(
      selectReplayBatch(messages, 0, 0n, replayBatchLimits({ maxRecords: 2 })),
    ).toHaveLength(2);
    expect(
      selectReplayBatch(
        messages,
        0,
        0n,
        replayBatchLimits({ maxPayloadBytes: 6 }),
      ),
    ).toHaveLength(2);
    expect(
      selectReplayBatch(messages, 2, 2n, replayBatchLimits({})),
    ).toHaveLength(1);
    expect(selectReplayBatch(messages, 3, 3n, replayBatchLimits({}))).toEqual(
      [],
    );
    expect(
      selectReplayBatch(
        [message(0, Buffer.from("k"), null)],
        0,
        0n,
        replayBatchLimits({}),
      ),
    ).toEqual([]);
    expect(
      selectReplayBatch(
        [message(0)],
        0,
        0n,
        replayBatchLimits({ maxPayloadBytes: 1 }),
      ),
    ).toEqual([]);
    expect(() => replayBatchLimits({ maxRecords: 1 })).toThrow(RangeError);
    expect(() => replayBatchLimits({ maxRecords: 1001 })).toThrow(RangeError);
    expect(() =>
      replayBatchLimits({ maxPayloadBytes: 65 * 1024 * 1024 }),
    ).toThrow(RangeError);
  });

  it("acknowledges only after processing completed", async () => {
    const order: string[] = [];
    await expect(
      tryReplayBatch(
        records,
        async () => {
          order.push("commit DB");
          return { records: ["processed", "processed"], nextOffset: 2n };
        },
        async (offset) => {
          expect(offset).toBe(2n);
          order.push("ack Kafka");
        },
      ),
    ).resolves.toBe("committed");
    expect(order).toEqual(["commit DB", "ack Kafka"]);
  });

  it("falls back without acknowledging on ordinary processing failure", async () => {
    const ack = vi.fn(async (_offset: bigint) => undefined);
    await expect(
      tryReplayBatch(
        records,
        async () => {
          throw new Error("handler failure");
        },
        ack,
      ),
    ).resolves.toBe("fallback");
    expect(ack).not.toHaveBeenCalled();
  });

  it("propagates crash, rebalance and inactive generation errors rather than identifying them as poison", async () => {
    const ack = vi.fn(async (_offset: bigint) => undefined);
    for (const error of [
      new ProjectionCrashError("crash"),
      new ProjectionRebalanceError("revoked"),
      new ProjectionGenerationError("retired"),
    ]) {
      await expect(
        tryReplayBatch(
          records,
          async () => {
            throw error;
          },
          ack,
        ),
      ).rejects.toBe(error);
    }
    expect(ack).not.toHaveBeenCalled();
  });

  it("does not fall back if transport acknowledgement fails after durable commit", async () => {
    const error = new Error("broker unavailable");
    await expect(
      tryReplayBatch(
        records,
        async () => ({ records: ["processed", "processed"], nextOffset: 2n }),
        async () => {
          throw error;
        },
      ),
    ).rejects.toBe(error);
  });

  it("refuses an incomplete durable checkpoint", async () => {
    const ack = vi.fn(async (_offset: bigint) => undefined);
    await expect(
      tryReplayBatch(
        records,
        async () => ({ records: ["processed"], nextOffset: 1n }),
        ack,
      ),
    ).rejects.toBeInstanceOf(ProjectionGapError);
    expect(ack).not.toHaveBeenCalled();
  });

  it("refuses new replay checkpoint after retention but allows a previously committed checkpoint", async () => {
    let checkpoint: string | undefined;
    const insert = vi.fn();
    const pool = {
      query: async (sql: string, values: string[]) => {
        if (sql.startsWith("SELECT next_offset"))
          return {
            rows: checkpoint === undefined ? [] : [{ next_offset: checkpoint }],
          };
        if (sql.startsWith("INSERT INTO projection_runtime.checkpoints")) {
          insert(values);
          checkpoint = values[4];
          return { rows: [] };
        }
        throw new Error("unexpected SQL");
      },
    } as unknown as Pool;
    const store = new ProjectionCheckpointStore(pool, {
      name: "inventory",
      generationId: "generation",
    });
    await expect(
      store.ensureAtLowWatermark("replay", 0, 5n, {
        requireReplayBeginning: true,
      }),
    ).rejects.toBeInstanceOf(ProjectionRetentionError);
    expect(insert).not.toHaveBeenCalled();
    await expect(
      store.ensureAtLowWatermark("replay", 0, 0n, {
        requireReplayBeginning: true,
      }),
    ).resolves.toBe(0n);
    checkpoint = "8";
    await expect(
      store.ensureAtLowWatermark("replay", 0, 5n, {
        requireReplayBeginning: true,
      }),
    ).resolves.toBe(8n);
    await expect(
      store.ensureAtLowWatermark("replay", 0, 9n, {
        requireReplayBeginning: true,
      }),
    ).rejects.toBeInstanceOf(ProjectionRetentionError);
  });
});
