import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { once } from "node:events";
import {
  canonicalJson,
  partitionKey,
  uuidv7,
  type StoredEvent,
} from "@event-store/contracts";
import {
  PostgresRowCollection,
  createRowCollectionHandler,
  ProjectionCheckpointStore,
  ProjectionTransactionRunner,
  updateProjectionRows,
  type ConsumedRecord,
  type ProjectionIdentity,
  type RowMutation,
  type RowJournalPolicy,
} from "@event-store/projection-runtime";
import { EventStoreStack } from "../fixtures/event-store-stack.js";
import type { Pool } from "pg";
const suite = process.env.RUN_INTEGRATION === "true" ? describe : describe.skip;
function record(partition: number, offset: bigint): ConsumedRecord {
  const event: StoredEvent = {
    eventId: uuidv7(),
    namespace: "inventory",
    aggregateType: "Stock",
    aggregateId: uuidv7(),
    streamRevision: "1",
    eventNumber: String(offset + 1n),
    eventName: "stock.changed",
    schemaVersion: 1,
    occurredAt: "2026-08-04T10:12:18.120Z",
    recordedAt: "2026-08-04T10:12:18.120Z",
    producerService: "inventory-command",
    context: {
      requestId: uuidv7(),
      correlationId: uuidv7(),
      causationId: null,
      actor: { kind: "service", subjectRef: "inventory-command" },
    },
    payload: {},
  };
  const value = canonicalJson(event);
  return {
    topic: "synthetic-row-events",
    partition,
    offset,
    key: partitionKey(event),
    value,
    headers: {
      id: event.eventId,
      type: event.eventName,
      envelopeHash: createHash("sha256").update(value).digest("hex"),
      namespace: event.namespace,
      aggregateType: event.aggregateType,
      streamRevision: event.streamRevision,
    },
  };
}
const up = (entityId: string, quantity: number): RowMutation => ({
  entityId,
  kind: "upsert",
  state: { quantity },
});
const del = (entityId: string): RowMutation => ({ entityId, kind: "delete" });
suite("transactional incremental row journal", () => {
  const stack = new EventStoreStack();
  let pool: Pool;
  beforeAll(async () => {
    await stack.start();
    pool = await stack.pool();
  }, 180_000);
  afterAll(async () => {
    await pool?.end();
    await stack.stop();
  }, 60_000);
  it("retains stable paged snapshots, tombstones and contiguous revision updates; invalidates old generations/leases", async () => {
    const identity: ProjectionIdentity = {
      name: "stock-rows",
      generationId: uuidv7(),
    };
    const register = (id: ProjectionIdentity, status: string) =>
      pool.query(
        "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,$3,clock_timestamp())",
        [id.name, id.generationId, status],
      );
    const policy = { retainedChanges: 1, hardLimit: 4 };
    await register(identity, "active");
    const cp = new ProjectionCheckpointStore(pool, identity);
    await cp.ensureAtLowWatermark("synthetic-row-events", 0, 0n);
    await cp.ensureAtLowWatermark("synthetic-row-events", 1, 0n);
    const runner = new ProjectionTransactionRunner(pool, identity, (e) => e);
    const collection = new PostgresRowCollection(pool, identity.name);
    const apply =
      (scope: string, changes: RowMutation[], fail = false) =>
      async (
        client: Parameters<
          Parameters<ProjectionTransactionRunner["process"]>[1]
        >[0],
      ) => {
        await updateProjectionRows(
          client,
          identity,
          scope,
          async () => changes,
          policy,
        );
        if (fail) throw new Error("rollback row journal");
      };
    const empty = await collection.createSnapshot("empty");
    expect(empty).toMatchObject({ revision: "0", rows: [] });
    expect(await collection.readAfter("empty", empty!.cursor, 10)).toEqual({
      type: "changes",
      changes: [],
    });
    const first = record(0, 0n),
      second = record(1, 0n);
    await Promise.all([
      runner.process(first, apply("warehouse-a", [up("a", 10)])),
      runner.process(second, apply("warehouse-a", [up("b", 5)])),
    ]);
    const snap = await collection.createSnapshot("warehouse-a", {}, 1);
    expect(snap).toMatchObject({
      revision: "2",
      nextAfter: "a",
      rows: [{ entityId: "a", state: { quantity: 10 } }],
    });
    await expect(
      collection.createSnapshot("warehouse-a", { maxRows: 1 }),
    ).rejects.toThrow("maximum snapshot rows");
    const third = record(0, 1n);
    await expect(
      runner.process(third, apply("warehouse-a", [del("a"), up("c", 7)], true)),
    ).rejects.toThrow("rollback row journal");
    expect(await cp.nextOffset("synthetic-row-events", 0)).toBe(1n);
    expect(await collection.readAfter("warehouse-a", snap!.cursor, 10)).toEqual(
      { type: "changes", changes: [] },
    );
    await runner.process(third, apply("warehouse-a", [del("a"), up("c", 7)]));
    const later = await collection.readSnapshotPage(
      "warehouse-a",
      snap!.snapshotId,
      snap!.nextAfter,
      1,
    );
    expect(later).toMatchObject({
      cursor: snap!.cursor,
      revision: "2",
      rows: [{ entityId: "b", state: { quantity: 5 } }],
    });
    expect(later?.nextAfter).toBeUndefined();
    const deltas = await collection.readAfter("warehouse-a", snap!.cursor, 10);
    expect(deltas).toMatchObject({
      type: "changes",
      changes: [
        { kind: "delete", entityId: "a", revision: "3" },
        {
          kind: "upsert",
          entityId: "c",
          revision: "4",
          state: { quantity: 7 },
        },
      ],
    });
    if (deltas.type !== "changes") throw new Error("missing changes");
    await expect(
      runner.process(third, apply("warehouse-a", [del("a"), up("c", 7)])),
    ).resolves.toBe("duplicate");
    expect(
      await collection.readAfter(
        "warehouse-a",
        deltas.changes.at(-1)!.cursor,
        10,
      ),
    ).toEqual({ type: "changes", changes: [] });
    expect(
      await collection.readSnapshotPage(
        "warehouse-b",
        snap!.snapshotId,
        undefined,
        1,
      ),
    ).toBeUndefined();
    expect(await collection.readAfter("warehouse-b", snap!.cursor, 10)).toEqual(
      { type: "resync" },
    );
    await runner.process(
      record(0, 2n),
      apply("warehouse-a", [up("d", 1), up("e", 2), up("f", 3)]),
    );
    // The hard revision bound invalidates a pinned snapshot and advances floor.
    expect(
      await collection.readSnapshotPage(
        "warehouse-a",
        snap!.snapshotId,
        undefined,
        1,
      ),
    ).toBeUndefined();
    expect(await collection.readAfter("warehouse-a", snap!.cursor, 10)).toEqual(
      { type: "resync" },
    );
    const now = await collection.createSnapshot("warehouse-a");
    expect(now?.rows.map((row) => row.entityId)).toEqual([
      "b",
      "c",
      "d",
      "e",
      "f",
    ]);
    const rebuilt = { name: identity.name, generationId: uuidv7() };
    await register(rebuilt, "building");
    const rebuiltRunner = new ProjectionTransactionRunner(
      pool,
      rebuilt,
      (e) => e,
    );
    await new ProjectionCheckpointStore(pool, rebuilt).ensureAtLowWatermark(
      "synthetic-row-events",
      0,
      0n,
    );
    await rebuiltRunner.process(record(0, 0n), async (client) => {
      await updateProjectionRows(client, rebuilt, "warehouse-a", async () => [
        up("new", 99),
      ]);
    });
    expect(
      (await collection.createSnapshot("warehouse-a"))?.rows.map(
        (row) => row.entityId,
      ),
    ).toEqual(["b", "c", "d", "e", "f"]);
    const transaction = await pool.connect();
    try {
      await transaction.query("BEGIN");
      await transaction.query(
        "UPDATE projection_runtime.generations SET status='retired' WHERE generation_id=$1",
        [identity.generationId],
      );
      await transaction.query(
        "UPDATE projection_runtime.generations SET status='active' WHERE generation_id=$1",
        [rebuilt.generationId],
      );
      await transaction.query("COMMIT");
    } finally {
      transaction.release();
    }
    expect(await collection.readAfter("warehouse-a", now!.cursor, 10)).toEqual({
      type: "resync",
    });
    expect(
      await collection.readSnapshotPage(
        "warehouse-a",
        now!.snapshotId,
        undefined,
        50,
      ),
    ).toBeUndefined();
    expect(
      (await collection.createSnapshot("warehouse-a"))?.rows,
    ).toMatchObject([{ entityId: "new", state: { quantity: 99 } }]);
  }, 30_000);
  it("delivers real database row changes through one grouped SSE stream and resumes each binding independently", async () => {
    const identity = { name: "group-rows", generationId: uuidv7() };
    await pool.query(
      "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'active',clock_timestamp())",
      [identity.name, identity.generationId],
    );
    const cp = new ProjectionCheckpointStore(pool, identity);
    await cp.ensureAtLowWatermark("synthetic-row-events", 0, 0n);
    const runner = new ProjectionTransactionRunner(pool, identity, (e) => e);
    const collection = new PostgresRowCollection(pool, identity.name);
    const handler = createRowCollectionHandler(collection, {
      authorize: async (req, scope) =>
        req.headers.authorization === "Bearer synthetic" &&
        ["alpha", "beta"].includes(scope),
      pollMs: 50,
      pageSize: 10,
    });
    const server = createServer((req, res) => void handler(req, res));
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    if (!address || typeof address === "string")
      throw new Error("server address");
    const base = `http://127.0.0.1:${address.port}`;
    const headers = {
      authorization: "Bearer synthetic",
      "content-type": "application/json",
    };
    const post = (
      path: string,
      body: unknown,
      signal = AbortSignal.timeout(4000),
    ) =>
      fetch(`${base}${path}`, {
        method: "POST",
        headers,
        body: JSON.stringify(body),
        signal,
      });
    const apply = (scope: string, revision: bigint, changes: RowMutation[]) =>
      runner.process(record(0, revision), async (client) => {
        await updateProjectionRows(
          client,
          identity,
          scope,
          async () => changes,
        );
      });
    let abort = new AbortController();
    async function readFrames(
      response: Response,
      count: number,
    ): Promise<
      Array<{ subscriptionId: string; cursor: string; changes: unknown[] }>
    > {
      const reader = response.body!.getReader();
      const frames: Array<{
        subscriptionId: string;
        cursor: string;
        changes: unknown[];
      }> = [];
      let buffer = "",
        decoder = new TextDecoder();
      while (frames.length < count) {
        const chunk = await reader.read();
        if (chunk.done) throw new Error("group stream closed");
        buffer += decoder.decode(chunk.value, { stream: true });
        const split = buffer.split("\n\n");
        buffer = split.pop()!;
        for (const frame of split) {
          if (frame.startsWith("event: changes"))
            frames.push(JSON.parse(frame.split("\ndata: ")[1]!));
        }
      }
      return frames;
    }
    try {
      await apply("alpha", 0n, [up("one", 1)]);
      await apply("beta", 1n, [up("two", 2)]);
      const alpha = (await (
        await post("/row-snapshots", { scope: "alpha" })
      ).json()) as { cursor: string };
      const beta = (await (
        await post("/row-snapshots", { scope: "beta" })
      ).json()) as { cursor: string };
      const subscription = [
        { id: "a", scope: "alpha", cursor: alpha.cursor },
        { id: "b", scope: "beta", cursor: beta.cursor },
      ];
      const stream = await post(
        "/row-stream",
        { subscriptions: subscription },
        AbortSignal.any([abort.signal, AbortSignal.timeout(8000)]),
      );
      await apply("alpha", 2n, [del("one")]);
      await apply("beta", 3n, [up("two", 3)]);
      const frames = await readFrames(stream, 2);
      expect(
        frames.find((frame) => frame.subscriptionId === "a")?.changes,
      ).toMatchObject([{ kind: "delete", entityId: "one", revision: "2" }]);
      expect(
        frames.find((frame) => frame.subscriptionId === "b")?.changes,
      ).toMatchObject([
        {
          kind: "upsert",
          entityId: "two",
          state: { quantity: 3 },
          revision: "2",
        },
      ]);
      abort.abort();
      abort = new AbortController();
      await apply("beta", 4n, [up("three", 4)]);
      const resume = await post(
        "/row-stream",
        {
          subscriptions: subscription.map((item) => ({
            ...item,
            cursor: frames.find((frame) => frame.subscriptionId === item.id)!
              .cursor,
          })),
        },
        AbortSignal.any([abort.signal, AbortSignal.timeout(8000)]),
      );
      const [missed] = await readFrames(resume, 1);
      expect(missed).toMatchObject({
        subscriptionId: "b",
        changes: [{ entityId: "three", revision: "3", state: { quantity: 4 } }],
      });
      expect((await collection.createSnapshot("alpha"))?.rows).toEqual([]);
      expect((await collection.createSnapshot("beta"))?.rows).toMatchObject([
        { entityId: "three", state: { quantity: 4 } },
        { entityId: "two", state: { quantity: 3 } },
      ]);
    } finally {
      abort.abort();
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  }, 30_000);
  it.each(["default", "batched"] as const)(
    "%s writes mixed disjoint mutations in logical order and distinguishes JSON null from tombstones",
    async (strategy) => {
      const policy: RowJournalPolicy =
        strategy === "batched" ? { mutationStrategy: "batched" } : {};
      const identity = {
        name: `mixed-${strategy}-journal`,
        generationId: uuidv7(),
      };
      await pool.query(
        "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'active',clock_timestamp())",
        [identity.name, identity.generationId],
      );
      const cp = new ProjectionCheckpointStore(pool, identity);
      await cp.ensureAtLowWatermark("synthetic-row-events", 0, 0n);
      const runner = new ProjectionTransactionRunner(pool, identity, (e) => e);
      const collection = new PostgresRowCollection(pool, identity.name);
      let mutationStatements = 0;
      const consume = async (
        offset: bigint,
        changes: RowMutation[],
        fail = false,
      ) =>
        runner.process(record(0, offset), async (client) => {
          const measuredClient = new Proxy(client, {
            get(target, key, receiver) {
              if (key === "query")
                return (...args: unknown[]) => {
                  if (
                    typeof args[0] === "string" &&
                    /(?:INSERT INTO|DELETE FROM) projection_runtime\.(?:row_values|row_journal)\b/.test(
                      args[0],
                    ) &&
                    !args[0].includes("WITH doomed")
                  )
                    mutationStatements++;
                  return Reflect.apply(target.query, target, args);
                };
              return Reflect.get(target, key, receiver);
            },
          });
          await updateProjectionRows(
            measuredClient,
            identity,
            "warehouse",
            async () => changes,
            policy,
          );
          if (fail) throw new Error("rollback strategy writes");
        });
      await consume(0n, []);
      expect(mutationStatements).toBe(0);
      const initial = await collection.createSnapshot("warehouse");
      expect(initial).toMatchObject({ revision: "0", rows: [] });
      await consume(1n, [
        up("z", 1),
        { entityId: "a", kind: "upsert", state: null },
        del("missing"),
      ]);
      expect(mutationStatements).toBe(strategy === "batched" ? 1 : 6);
      await consume(2n, [
        del("z"),
        { entityId: "nullable", kind: "upsert", state: null },
        up("a", 2),
      ]);
      expect(
        (await collection.createSnapshot("warehouse"))?.rows,
      ).toMatchObject([
        { entityId: "a", revision: "6", state: { quantity: 2 } },
        { entityId: "nullable", revision: "5", state: null },
      ]);
      const changes = await collection.readAfter(
        "warehouse",
        initial!.cursor,
        10,
      );
      expect(changes).toMatchObject({
        type: "changes",
        changes: [
          { entityId: "z", kind: "upsert", revision: "1" },
          { entityId: "a", kind: "upsert", state: null, revision: "2" },
          { entityId: "missing", kind: "delete", revision: "3" },
          { entityId: "z", kind: "delete", revision: "4" },
          { entityId: "nullable", kind: "upsert", state: null, revision: "5" },
          {
            entityId: "a",
            kind: "upsert",
            revision: "6",
            state: { quantity: 2 },
          },
        ],
      });
      await expect(consume(3n, [up("same", 1), del("same")])).rejects.toThrow(
        "duplicate entity",
      );
      await expect(
        consume(3n, [up("a", 9), del("nullable")], true),
      ).rejects.toThrow("rollback strategy writes");
      expect(await cp.nextOffset("synthetic-row-events", 0)).toBe(3n);
      expect((await collection.createSnapshot("warehouse"))?.revision).toBe(
        "6",
      );
      expect(
        (await collection.createSnapshot("warehouse"))?.rows,
      ).toMatchObject([
        { entityId: "a", revision: "6", state: { quantity: 2 } },
        { entityId: "nullable", revision: "5", state: null },
      ]);
      mutationStatements = 0;
      await consume(3n, [up("single", 7)]);
      expect(mutationStatements).toBe(strategy === "batched" ? 1 : 2);
      await consume(4n, [del("single")]);
      expect(mutationStatements).toBe(strategy === "batched" ? 2 : 4);
      expect(
        await collection.releaseSnapshot("warehouse", initial!.snapshotId),
      ).toBe(true);
      expect((await collection.createSnapshot("warehouse"))?.revision).toBe(
        "8",
      );
    },
    30_000,
  );
});
