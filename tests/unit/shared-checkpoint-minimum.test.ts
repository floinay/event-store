import { describe, expect, it, vi } from "vitest";
import type { Pool } from "pg";
import {
  ProjectionCheckpointStore,
  SharedProjectionFanout,
  type ProjectionIdentity,
} from "@event-store/projection-runtime";
import { uuidv7 } from "@event-store/contracts";
const identity = (name: string): ProjectionIdentity => ({
  name,
  generationId: uuidv7(),
});

describe("shared durable minimum read", () => {
  it("reads all same-pool real member checkpoints in one parameterized statement and refuses missing members", async () => {
    const ids = [identity("slow"), identity("fast")];
    const query = vi.fn(async () => ({
      rows: [{ present: 2, minimum: "9007199254740993" }],
    }));
    const pool = { query } as unknown as Pool;
    const stores = ids.map((id) => new ProjectionCheckpointStore(pool, id));
    const fanout = new SharedProjectionFanout(
      identity("delivery"),
      stores.map((checkpoint) => ({
        checkpoint,
        runner: {
          projectionIdentity: checkpoint.projectionIdentity,
          process: async () => "processed",
        },
        apply: async () => undefined,
      })),
      async () => undefined,
    );
    expect(await fanout.nextOffset("test-topic", 4)).toBe(9007199254740993n);
    expect(query).toHaveBeenCalledTimes(1);
    expect(query).toHaveBeenCalledWith(
      expect.stringContaining("LEFT JOIN projection_runtime.checkpoints"),
      [
        ids.map((id) => id.name),
        ids.map((id) => id.generationId),
        "test-topic",
        4,
      ],
    );
    query.mockResolvedValueOnce({
      rows: [{ present: 1, minimum: "9007199254740993" }],
    });
    expect(await fanout.nextOffset("test-topic", 4)).toBeUndefined();
  });
  it("preserves different-pool and custom checkpoint reads", async () => {
    const firstQuery = vi.fn(async () => ({ rows: [{ next_offset: "11" }] }));
    const secondQuery = vi.fn(async () => ({ rows: [{ next_offset: "7" }] }));
    const first = new ProjectionCheckpointStore(
      { query: firstQuery } as unknown as Pool,
      identity("first"),
    );
    const second = new ProjectionCheckpointStore(
      { query: secondQuery } as unknown as Pool,
      identity("second"),
    );
    expect(
      await ProjectionCheckpointStore.minimumNextOffset(
        [first, second],
        "topic",
        0,
      ),
    ).toBe(7n);
    expect(firstQuery).toHaveBeenCalledTimes(1);
    expect(secondQuery).toHaveBeenCalledTimes(1);
    class Custom extends ProjectionCheckpointStore {
      override async nextOffset() {
        return 3n;
      }
    }
    const custom = new Custom(
      { query: firstQuery } as unknown as Pool,
      identity("custom"),
    );
    expect(
      await ProjectionCheckpointStore.minimumNextOffset(
        [first, custom],
        "topic",
        0,
      ),
    ).toBe(3n);
  });
});
