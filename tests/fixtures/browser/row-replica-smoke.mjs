import {
  GroupedReplicaConnection,
  IndexedDbReplicaStorage,
  ReplicaLimitError,
  ReplicaProtocolError,
  ReplicaSessionExpired,
  RowReplica,
  consumeGroupedReplicaStream,
} from "/replica/index.js";
const assert = (condition, message) => {
  if (!condition) throw new Error(message);
};
const equal = (a, b, message) =>
  assert(JSON.stringify(a) === JSON.stringify(b), message);
const rejects = async (work, ErrorClass) => {
  try {
    await work();
    throw new Error("Expected rejection");
  } catch (error) {
    assert(
      error instanceof ErrorClass,
      `Expected ${ErrorClass.name}, got ${error}`,
    );
  }
};
const pos = (n) => ({ cursor: `cursor-${n}`, revision: String(n) });
const row = (entityId, n, state = n) => ({
  entityId,
  revision: String(n),
  state: { quantity: state },
});
const upsert = (entityId, n, state = n) => ({
  ...pos(n),
  entityId,
  kind: "upsert",
  state: { quantity: state },
});
const remove = (entityId, n) => ({ ...pos(n), entityId, kind: "delete" });
const snapshot = (n, rows, nextAfter) => ({
  ...pos(n),
  snapshotId: "snapshot-a",
  rows,
  ...(nextAfter === undefined ? {} : { nextAfter }),
});
const fence = { scope: "warehouse-a", generation: "generation-1" };
const name = "row-replica-real-browser-smoke";
let storage, secondStorage;
try {
  storage = await IndexedDbReplicaStorage.open({ name });
  let manager = new RowReplica(storage, { maxRows: 2 }),
    alice = await manager.openPrincipal("alice"),
    replica = await alice.openBinding("stock", fence);
  let stage = await replica.beginSnapshot(snapshot(1, [row("previous", 1)]));
  await replica.activateSnapshot(stage.slot, pos(1));
  stage = await replica.beginSnapshot(snapshot(3, [row("a", 2)], "a"));
  equal(
    (await replica.readPage({ limit: 5 })).rows,
    [row("previous", 1)],
    "staged data leaked",
  );
  storage.close();
  storage = await IndexedDbReplicaStorage.open({ name });
  manager = new RowReplica(storage, { maxRows: 2 });
  alice = await manager.openPrincipal("alice");
  replica = await alice.openBinding("stock", fence);
  equal(
    (await replica.status()).staging.nextAfter,
    "a",
    "staging continuation not durable",
  );
  await rejects(
    () =>
      replica.appendSnapshotPage(
        stage.slot,
        "a",
        snapshot(3, [row("b", 3), row("a", 2)]),
      ),
    ReplicaLimitError,
  );
  equal(
    (await replica.status()).staging.rowCount,
    1,
    "failed page changed staged metadata",
  );
  await replica.appendSnapshotPage(stage.slot, "a", snapshot(3, [row("b", 3)]));
  await replica.applySnapshotChanges(stage.slot, [
    remove("a", 4),
    upsert("b", 5, 10),
  ]);
  await replica.activateSnapshot(stage.slot, pos(5));
  equal(
    (await replica.readPage({ limit: 5 })).rows,
    [row("b", 5, 10)],
    "snapshot replay wrong",
  );
  secondStorage = await IndexedDbReplicaStorage.open({ name });
  const tabManager = new RowReplica(secondStorage, { maxRows: 2 });
  const tab = await (
    await tabManager.openPrincipal("alice")
  ).openBinding("stock", fence);
  await rejects(
    () => replica.applyLiveChanges([upsert("c", 6), upsert("d", 7)]),
    ReplicaLimitError,
  );
  equal(
    (await tab.status()).active.position,
    pos(5),
    "rollback advanced cursor",
  );
  equal(
    (await tab.readPage({ limit: 5 })).rows,
    [row("b", 5, 10)],
    "rollback leaked row",
  );
  const result = await Promise.all([
    tab.applyLiveChanges([upsert("c", 6)]),
    replica.applyLiveChanges([upsert("c", 6)]),
  ]);
  equal(
    result.map((r) => r.applied).sort(),
    [0, 1],
    "concurrent duplicate changed state twice",
  );
  const group = await GroupedReplicaConnection.open([
    { id: "stock-subscription", replica },
  ]);
  await consumeGroupedReplicaStream("/group", group);
  equal(
    (await tab.status()).active.position,
    pos(8),
    "grouped HTTP cursor not durable",
  );
  equal(
    (await tab.readPage({ limit: 5 })).rows,
    [row("c", 8, 30)],
    "grouped HTTP rows wrong",
  );
  const bob = await (
    await tabManager.openPrincipal("bob")
  ).openBinding("stock", fence);
  const bobStage = await bob.beginSnapshot(snapshot(1, [row("bob", 1)]));
  await bob.activateSnapshot(bobStage.slot, pos(1));
  await alice.logout();
  await rejects(() => tab.status(), ReplicaSessionExpired);
  equal(
    (
      await (
        await (await manager.openPrincipal("alice")).openBinding("stock", fence)
      ).readPage({ limit: 5 })
    ).rows,
    [],
    "logout did not purge",
  );
  equal(
    (await bob.readPage({ limit: 5 })).rows,
    [row("bob", 1)],
    "logout crossed principal boundary",
  );
  // Duplicate row detection also operates on the real stored staging rows.
  const bobStage2 = await bob.beginSnapshot(snapshot(2, [row("a", 1)], "a"));
  await rejects(
    () =>
      bob.appendSnapshotPage(bobStage2.slot, "a", snapshot(2, [row("a", 1)])),
    ReplicaProtocolError,
  );
  equal(
    (await bob.status()).staging.rowCount,
    1,
    "duplicate stage row changed metadata",
  );
  const resultEl = document.getElementById("result");
  resultEl.textContent = "ROW_REPLICA_BROWSER_PASS";
} catch (error) {
  document.getElementById("result").textContent =
    `ROW_REPLICA_BROWSER_FAIL ${error.stack ?? error}`;
} finally {
  storage?.close();
  secondStorage?.close();
}

await fetch("/result", {
  method: "POST",
  body: document.getElementById("result").textContent,
});
