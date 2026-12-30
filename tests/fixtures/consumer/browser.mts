import {
  RowReplica,
  MemoryReplicaStorage,
  IndexedDbReplicaStorage,
} from "@event-store/row-replica";

const replica = new RowReplica(new MemoryReplicaStorage());
const principal = await replica.openPrincipal("synthetic-principal");
const binding = await principal.openBinding("catalog", {
  scope: "synthetic-scope",
  generation: "one",
});
const stage = await binding.beginSnapshot({
  snapshotId: "snapshot",
  cursor: "zero",
  revision: "0",
  scope: "synthetic-scope",
  generation: "one",
  rows: [],
});
await binding.activateSnapshot(stage.slot, { cursor: "zero", revision: "0" });
await binding.applyLiveChanges([
  {
    kind: "upsert",
    entityId: "doc",
    revision: "1",
    cursor: "one",
    state: { title: "Synthetic document" },
  },
]);
if ((await binding.readPage({ limit: 10 })).rows[0]?.entityId !== "doc")
  throw new Error("row replica did not apply the change");
if (typeof IndexedDbReplicaStorage !== "function")
  throw new Error("IndexedDB adapter is not exported");
console.log(
  "row replica consumer: browser-only typecheck and in-memory snapshot/live state passed",
);
