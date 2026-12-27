import { describe, expect, it } from "vitest";
import {
  BindingReplica,
  GroupedReplicaConnection,
  MemoryReplicaStorage,
  ReplicaFenceError,
  ReplicaLimitError,
  ReplicaProtocolError,
  ReplicaSessionExpired,
  ReplicaStaleReadError,
  RowReplica,
  consumeGroupedReplicaStream,
} from "../../packages/row-replica/src/index.js";
import type {
  ReplicaLimits,
  RowChange,
  SnapshotPage,
} from "../../packages/row-replica/src/index.js";
const fence = { scope: "warehouse-a", generation: "generation-1" };
const pos = (n: number) => ({ cursor: `cursor-${n}`, revision: String(n) });
const row = (id: string, n: number, state: number = n) => ({
  entityId: id,
  revision: String(n),
  state: { quantity: state },
});
const upsert = (id: string, n: number, state: number = n): RowChange => ({
  ...pos(n),
  entityId: id,
  kind: "upsert",
  state: { quantity: state },
});
const remove = (id: string, n: number): RowChange => ({
  ...pos(n),
  entityId: id,
  kind: "delete",
});
const snapshot = (
  n: number,
  rows: SnapshotPage["rows"],
  nextAfter?: string,
  snapshotId = "snapshot-1",
): SnapshotPage => ({
  ...pos(n),
  snapshotId,
  rows,
  ...(nextAfter === undefined ? {} : { nextAfter }),
});
async function setup(limits: ReplicaLimits = {}) {
  const memory = new MemoryReplicaStorage(),
    manager = new RowReplica(memory, limits),
    principal = await manager.openPrincipal("alice"),
    replica = await principal.openBinding("stock", fence);
  return { memory, manager, principal, replica };
}
async function activate(
  replica: BindingReplica,
  n: number,
  rows: SnapshotPage["rows"],
) {
  const stage = await replica.beginSnapshot(snapshot(n, rows));
  await replica.activateSnapshot(stage.slot, pos(n));
}
async function rows(replica: BindingReplica) {
  return (await replica.readPage({ limit: 20 })).rows;
}

describe("durable row replica protocol", () => {
  it("stages stable pages invisibly and atomically activates only at the replay boundary", async () => {
    const { memory, replica } = await setup();
    await activate(replica, 2, [row("old", 2)]);
    const stage = await replica.beginSnapshot(snapshot(5, [row("a", 3)], "a"));
    expect(await rows(replica)).toEqual([row("old", 2)]);
    await expect(replica.activateSnapshot(stage.slot, pos(5))).rejects.toThrow(
      ReplicaProtocolError,
    );
    const restarted = await (
      await new RowReplica(memory).openPrincipal("alice")
    ).openBinding("stock", fence);
    expect((await restarted.status()).staging).toMatchObject({
      slot: stage.slot,
      nextAfter: "a",
      rowCount: 1,
    });
    await expect(
      restarted.appendSnapshotPage(
        stage.slot,
        "wrong",
        snapshot(5, [row("b", 5)]),
      ),
    ).rejects.toThrow(ReplicaProtocolError);
    await expect(
      restarted.appendSnapshotPage(
        stage.slot,
        "a",
        snapshot(5, [row("b", 5)], undefined, "wrong-snapshot"),
      ),
    ).rejects.toThrow(ReplicaProtocolError);
    await restarted.appendSnapshotPage(
      stage.slot,
      "a",
      snapshot(5, [row("b", 5)]),
    );
    expect(
      await restarted.applySnapshotChanges(stage.slot, [
        upsert("b", 6, 12),
        remove("a", 7),
      ]),
    ).toMatchObject({ kind: "applied", position: pos(7), applied: 2 });
    expect(await rows(restarted)).toEqual([row("old", 2)]);
    await expect(
      restarted.activateSnapshot(stage.slot, pos(6)),
    ).rejects.toThrow(ReplicaProtocolError);
    await restarted.activateSnapshot(stage.slot, pos(7));
    expect(await rows(restarted)).toEqual([row("b", 6, 12)]);
    expect((await restarted.status()).staging).toBeNull();
    expect((await restarted.status()).active?.position).toEqual(pos(7));
  });
  it("rolls back a page that repeats an entity across previous pages", async () => {
    const { replica } = await setup();
    const stage = await replica.beginSnapshot(snapshot(4, [row("a", 1)], "a"));
    await expect(
      replica.appendSnapshotPage(
        stage.slot,
        "a",
        snapshot(4, [row("b", 2), row("a", 1)]),
      ),
    ).rejects.toThrow(ReplicaProtocolError);
    expect((await replica.status()).staging?.rowCount).toBe(1);
    await replica.appendSnapshotPage(
      stage.slot,
      "a",
      snapshot(4, [row("b", 2)]),
    );
    await replica.activateSnapshot(stage.slot, pos(4));
    expect(await rows(replica)).toEqual([row("a", 1), row("b", 2)]);
  });
  it("supports an empty revision-zero collection, duplicate delivery and tombstones", async () => {
    const { replica } = await setup();
    await activate(replica, 0, []);
    expect(
      await replica.applyLiveChanges([upsert("a", 1), upsert("b", 2)]),
    ).toMatchObject({ kind: "applied", applied: 2 });
    expect(
      await replica.applyLiveChanges([
        upsert("a", 1),
        upsert("b", 2),
        remove("a", 3),
        remove("missing", 4),
      ]),
    ).toMatchObject({
      kind: "applied",
      duplicates: 2,
      applied: 2,
      position: pos(4),
    });
    expect(await rows(replica)).toEqual([row("b", 2)]);
    expect((await replica.status()).active?.rowCount).toBe(1);
  });
  it("fences a gap without partially applying the prefix, and rejects conflicting equal-revision cursors", async () => {
    const { replica } = await setup();
    await activate(replica, 1, [row("a", 1)]);
    expect(
      await replica.applyLiveChanges([upsert("a", 2, 20), upsert("b", 4)]),
    ).toEqual({ kind: "resync" });
    expect(await rows(replica)).toEqual([row("a", 1)]);
    expect((await replica.status()).active?.position).toEqual(pos(1));
    expect((await replica.status()).needsSnapshot).toBe(true);
    expect(await replica.applyLiveChanges([upsert("a", 2)])).toEqual({
      kind: "resync",
    });
    await activate(replica, 4, [row("b", 4)]);
    expect(
      await replica.applyLiveChanges([
        { ...upsert("b", 4), cursor: "conflicting" },
      ]),
    ).toEqual({ kind: "resync" });
  });
  it("rolls back bounded writes, rejects malformed state, preserves the durable cursor", async () => {
    const { replica } = await setup({ maxRows: 2, maxStateBytes: 40 });
    await activate(replica, 1, [row("a", 1)]);
    await expect(
      replica.applyLiveChanges([upsert("b", 2), upsert("c", 3)]),
    ).rejects.toThrow(ReplicaLimitError);
    expect(await rows(replica)).toEqual([row("a", 1)]);
    expect((await replica.status()).active?.position).toEqual(pos(1));
    await expect(
      replica.applyLiveChanges([{ ...upsert("b", 2), state: "x".repeat(100) }]),
    ).rejects.toThrow(ReplicaLimitError);
    await expect(
      replica.applyLiveChanges([{ ...upsert("b", 2), state: NaN }]),
    ).rejects.toThrow(ReplicaProtocolError);
    expect((await replica.status()).active?.position).toEqual(pos(1));
  });
  it("never activates a staged state behind an independently advanced live view", async () => {
    const { replica } = await setup();
    await activate(replica, 2, [row("old", 2)]);
    const stage = await replica.beginSnapshot(snapshot(3, [row("new", 3)]));
    await replica.applyLiveChanges([upsert("old", 3), upsert("old", 4)]);
    await expect(replica.activateSnapshot(stage.slot, pos(3))).rejects.toThrow(
      ReplicaProtocolError,
    );
    await replica.applySnapshotChanges(stage.slot, [upsert("old", 4)]);
    await replica.activateSnapshot(stage.slot, pos(4));
    expect((await replica.status()).active?.position).toEqual(pos(4));
  });
  it("stale staging slots and generation/scope handles cannot mutate a replacement", async () => {
    const { principal, replica } = await setup();
    await activate(replica, 1, [row("a", 1)]);
    const stale = await replica.beginSnapshot(
      snapshot(2, [row("a", 2)], "a", "old"),
    );
    await replica.beginSnapshot(snapshot(2, [row("b", 2)], "b", "new"));
    await expect(
      replica.appendSnapshotPage(stale.slot, "a", snapshot(2, [])),
    ).rejects.toThrow(ReplicaFenceError);
    const next = { scope: "warehouse-b", generation: "generation-2" };
    await expect(principal.openBinding("stock", next)).rejects.toThrow(
      ReplicaFenceError,
    );
    const rebound = await replica.rebind(next);
    expect(await rows(rebound)).toEqual([]);
    await expect(replica.status()).rejects.toThrow(ReplicaFenceError);
    await expect(replica.applyLiveChanges([upsert("a", 2)])).rejects.toThrow(
      ReplicaFenceError,
    );
    const purged = await rebound.rebind(next);
    await expect(rebound.beginSnapshot(snapshot(0, []))).rejects.toThrow(
      ReplicaFenceError,
    );
    expect((await purged.status()).needsSnapshot).toBe(true);
  });
  it("isolates principals and atomically revokes all older handles on logout, even across tabs", async () => {
    const { manager, principal, replica, memory } = await setup();
    await activate(replica, 1, [row("alice", 1)]);
    const other = await (
      await manager.openPrincipal("bob")
    ).openBinding("stock", fence);
    await activate(other, 1, [row("bob", 1)]);
    const tab = await (
      await new RowReplica(memory).openPrincipal("alice")
    ).openBinding("stock", fence);
    expect(await rows(tab)).toEqual([row("alice", 1)]);
    await principal.logout();
    await expect(tab.status()).rejects.toThrow(ReplicaSessionExpired);
    await expect(tab.beginSnapshot(snapshot(0, []))).rejects.toThrow(
      ReplicaSessionExpired,
    );
    const reopened = await (
      await manager.openPrincipal("alice")
    ).openBinding("stock", fence);
    expect(await rows(reopened)).toEqual([]);
    expect(await rows(other)).toEqual([row("bob", 1)]);
  });
  it("serializes concurrent duplicate batches and rejects stale local pagination tokens", async () => {
    const { manager, replica } = await setup();
    await activate(replica, 2, [row("a", 1), row("b", 2)]);
    const tab = await (
      await manager.openPrincipal("alice")
    ).openBinding("stock", fence);
    const results = await Promise.all([
      tab.applyLiveChanges([upsert("c", 3)]),
      replica.applyLiveChanges([upsert("c", 3)]),
    ]);
    expect(
      results.map((r) => (r.kind === "applied" ? r.applied : -1)).sort(),
    ).toEqual([0, 1]);
    const first = await replica.readPage({ limit: 1 });
    expect(first.nextAfter).toBe("a");
    const second = await replica.readPage({
      limit: 1,
      after: first.nextAfter!,
      expected: first.token!,
    });
    expect(second.rows).toEqual([row("b", 2)]);
    await tab.applyLiveChanges([remove("b", 4)]);
    await expect(
      replica.readPage({
        limit: 1,
        after: first.nextAfter!,
        expected: first.token!,
      }),
    ).rejects.toThrow(ReplicaStaleReadError);
  });
});

describe("grouped replica protocol", () => {
  it("routes subscriptions independently, refuses foreign ids, resyncs one binding only", async () => {
    const { principal, replica } = await setup();
    await activate(replica, 0, []);
    const second = await principal.openBinding("second", {
      ...fence,
      scope: "warehouse-b",
    });
    await activate(second, 0, []);
    const group = await GroupedReplicaConnection.open([
      { id: "first", replica },
      { id: "second", replica: second },
    ]);
    expect(group.request.subscriptions).toEqual([
      { id: "first", scope: "warehouse-a", cursor: "cursor-0" },
      { id: "second", scope: "warehouse-b", cursor: "cursor-0" },
    ]);
    await expect(
      group.consume({ event: "resync", data: { subscriptionId: "unknown" } }),
    ).rejects.toThrow(ReplicaProtocolError);
    await expect(
      group.consume({
        event: "changes",
        data: {
          subscriptionId: "first",
          cursor: "wrong",
          changes: [upsert("a", 1)],
        },
      }),
    ).rejects.toThrow(ReplicaProtocolError);
    await group.consume({
      event: "changes",
      data: {
        subscriptionId: "first",
        cursor: "cursor-1",
        changes: [upsert("a", 1)],
      },
    });
    await group.consume({
      event: "resync",
      data: { subscriptionId: "second" },
    });
    expect(await rows(replica)).toEqual([row("a", 1)]);
    expect((await second.status()).needsSnapshot).toBe(true);
    expect((await replica.status()).needsSnapshot).toBe(false);
  });
  it("purges a denied binding and validates explicit server snapshot authority", async () => {
    const { principal, replica } = await setup();
    const other = await principal.openBinding("other", {
      scope: "other",
      generation: "generation-1",
    });
    await expect(
      replica.beginSnapshot({
        ...snapshot(1, [row("bad", 1)]),
        scope: "warehouse-a",
        generation: "wrong",
      }),
    ).rejects.toThrow(ReplicaFenceError);
    const stage = await replica.beginSnapshot({
      ...snapshot(1, [row("a", 1)]),
      ...fence,
    });
    await replica.activateSnapshot(stage.slot, pos(1));
    await activate(other, 1, [row("b", 1)]);
    const group = await GroupedReplicaConnection.open([
      { id: "a", replica },
      { id: "b", replica: other },
    ]);
    expect(
      await group.consume({ event: "denied", data: { subscriptionId: "a" } }),
    ).toEqual({ subscriptionId: "a", kind: "denied" });
    await expect(replica.status()).rejects.toThrow(ReplicaFenceError);
    expect(await rows(other)).toEqual([row("b", 1)]);
    const reauthorized = await principal.openBinding("stock", fence);
    expect((await reauthorized.status()).active).toBeNull();
  });
  it("an obsolete connection reset cannot invalidate a newer durable cursor", async () => {
    const { replica } = await setup();
    await activate(replica, 0, []);
    const old = await GroupedReplicaConnection.open([{ id: "sub", replica }]);
    await replica.applyLiveChanges([upsert("a", 1)]);
    expect(
      await old.consume({ event: "resync", data: { subscriptionId: "sub" } }),
    ).toEqual({ subscriptionId: "sub", kind: "obsolete" });
    expect((await replica.status()).needsSnapshot).toBe(false);
  });
  it("consumes split UTF-8 SSE frames, reconnects from per-binding durable cursor, drops incomplete frame", async () => {
    const { replica } = await setup();
    await activate(replica, 0, []);
    const group = await GroupedReplicaConnection.open([{ id: "sub", replica }]);
    const first = {
      subscriptionId: "sub",
      cursor: "cursor-1",
      changes: [{ ...upsert("a", 1), state: { name: "🌿" } }],
    };
    const incomplete = {
      subscriptionId: "sub",
      cursor: "cursor-2",
      changes: [upsert("b", 2)],
    };
    const wire = new TextEncoder().encode(
      `: heartbeat\r\n\r\nevent: changes\r\ndata: ${JSON.stringify(first)}\r\n\r\nevent: changes\ndata: ${JSON.stringify(incomplete)}\n`,
    );
    let requestBody = "";
    await consumeGroupedReplicaStream("https://example.test/group", group, {
      fetch: async (_url, init) => {
        requestBody = String(init?.body);
        expect(init?.method).toBe("POST");
        expect(new Headers(init?.headers).has("Last-Event-ID")).toBe(false);
        return new Response(
          new ReadableStream({
            start(controller) {
              for (let i = 0; i < wire.length; i += 3)
                controller.enqueue(wire.slice(i, i + 3));
              controller.close();
            },
          }),
          { headers: { "content-type": "text/event-stream; charset=utf-8" } },
        );
      },
    });
    expect(JSON.parse(requestBody)).toEqual({
      subscriptions: [{ id: "sub", scope: "warehouse-a", cursor: "cursor-0" }],
    });
    expect(await rows(replica)).toEqual([
      { entityId: "a", revision: "1", state: { name: "🌿" } },
    ]);
    const reconnect = await GroupedReplicaConnection.open([
      { id: "sub", replica },
    ]);
    expect(reconnect.request.subscriptions[0]?.cursor).toBe("cursor-1");
  });
  it("rejects an over-budget frame before applying it", async () => {
    const { replica } = await setup();
    await activate(replica, 0, []);
    const group = await GroupedReplicaConnection.open([{ id: "sub", replica }]);
    await expect(
      consumeGroupedReplicaStream("https://example.test/group", group, {
        maxFrameBytes: 20,
        fetch: async () =>
          new Response(`event: changes\ndata: ${"x".repeat(80)}\n\n`, {
            headers: { "content-type": "text/event-stream" },
          }),
      }),
    ).rejects.toThrow(ReplicaLimitError);
    expect((await replica.status()).active?.position).toEqual(pos(0));
  });
});
