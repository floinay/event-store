import fc from "fast-check";
import { describe, expect, it } from "vitest";
import {
  MemoryReplicaStorage,
  ReplicaLimitError,
  RowReplica,
} from "../../packages/row-replica/src/index.js";
import type {
  ReplicaStorage,
  ReplicaTransaction,
  RowChange,
  ReplicaRowWrite,
} from "../../packages/row-replica/src/index.js";

const position = (n: number) => ({ cursor: `c-${n}`, revision: String(n) });
const row = (id: string, n: number) => ({
  entityId: id,
  revision: String(n),
  state: { n },
});
const upsert = (id: string, n: number): RowChange => ({
  ...position(n),
  entityId: id,
  kind: "upsert",
  state: { n },
});
const remove = (id: string, n: number): RowChange => ({
  ...position(n),
  entityId: id,
  kind: "delete",
});
const fence = { scope: "synthetic-scope", generation: "g1" };
function legacyStorage(memory: MemoryReplicaStorage): ReplicaStorage {
  return {
    transaction: (work) =>
      memory.transaction((tx) => {
        const legacy: ReplicaTransaction = { ...tx };
        delete legacy.hasRows;
        delete legacy.writeRows;
        return work(legacy);
      }),
  };
}
async function setup(storage: ReplicaStorage, maxRows = 8) {
  const replica = await (
    await new RowReplica(storage, { maxRows }).openPrincipal("principal")
  ).openBinding("binding", fence);
  const page = await replica.beginSnapshot({
    ...position(2),
    snapshotId: "snapshot",
    rows: [row("a", 1), row("b", 2)],
  });
  await replica.activateSnapshot(page.slot, position(2));
  return replica;
}

describe("bounded bulk replica writes", () => {
  it("preserves row-at-a-time semantics for ordered repeated changes, deletions and limits", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.record({
            id: fc.constantFrom("a", "b", "c", "d", "e"),
            kind: fc.constantFrom("put", "delete"),
          }),
          { minLength: 0, maxLength: 25 },
        ),
        fc.integer({ min: 2, max: 5 }),
        async (operations, maxRows) => {
          const bulk = await setup(new MemoryReplicaStorage(), maxRows),
            legacy = await setup(
              legacyStorage(new MemoryReplicaStorage()),
              maxRows,
            );
          const changes = operations.map((op, index) =>
            op.kind === "put"
              ? upsert(op.id, index + 3)
              : remove(op.id, index + 3),
          );
          const outcome = async (replica: typeof bulk) => {
            try {
              return { result: await replica.applyLiveChanges(changes) };
            } catch (error) {
              return {
                error:
                  error instanceof Error
                    ? error.constructor.name
                    : String(error),
              };
            }
          };
          expect(await outcome(bulk)).toEqual(await outcome(legacy));
          expect(await bulk.status()).toEqual(await legacy.status());
          expect(await bulk.readPage({ limit: 20 })).toEqual(
            await legacy.readPage({ limit: 20 }),
          );
        },
      ),
      { seed: 481197, numRuns: 80 },
    );
  });
  it("uses one existence probe per unique ID and only final distinct mutations", async () => {
    const memory = new MemoryReplicaStorage();
    let probes: string[] = [];
    let writes: ReplicaRowWrite[] = [];
    const observed: ReplicaStorage = {
      transaction: (work) =>
        memory.transaction((tx) =>
          work({
            ...tx,
            hasRows: async (address, slot, ids) => {
              probes = [...ids];
              return tx.hasRows!(address, slot, ids);
            },
            writeRows: async (address, slot, ops) => {
              writes = [...ops];
              await tx.writeRows!(address, slot, ops);
            },
          }),
        ),
    };
    const replica = await setup(observed);
    const changes = [
      upsert("a", 3),
      upsert("a", 4),
      upsert("c", 5),
      remove("c", 6),
      remove("b", 7),
      upsert("a", 8),
    ];
    expect(await replica.applyLiveChanges(changes)).toMatchObject({
      kind: "applied",
      position: position(8),
      applied: 6,
    });
    expect(probes).toEqual(["a", "c", "b"]);
    expect(writes).toEqual([
      { kind: "put", row: row("a", 8) },
      { kind: "delete", entityId: "b" },
    ]);
    expect((await replica.readPage({ limit: 8 })).rows).toEqual([row("a", 8)]);
  });
  it("still rejects an intermediate row-limit violation even when final coalesced row would vanish", async () => {
    const replica = await setup(new MemoryReplicaStorage(), 2);
    await expect(
      replica.applyLiveChanges([upsert("c", 3), remove("c", 4)]),
    ).rejects.toThrow(ReplicaLimitError);
    expect((await replica.status()).active?.position).toEqual(position(2));
    expect((await replica.readPage({ limit: 8 })).rows).toEqual([
      row("a", 1),
      row("b", 2),
    ]);
  });
});
