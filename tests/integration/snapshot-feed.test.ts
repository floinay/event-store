import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createHash } from "node:crypto";
import {
  canonicalJson,
  partitionKey,
  uuidv7,
  type StoredEvent,
} from "@event-store/contracts";
import {
  PostgresSnapshotFeed,
  ProjectionCheckpointStore,
  ProjectionTransactionRunner,
  updateProjectionSnapshot,
  type ConsumedRecord,
  type ProjectionIdentity,
} from "@event-store/projection-runtime";
import { EventStoreStack } from "../fixtures/event-store-stack.js";
import type { Pool } from "pg";
const suite = process.env.RUN_INTEGRATION === "true" ? describe : describe.skip;
function event(partition: number, offset: bigint): ConsumedRecord {
  const envelope: StoredEvent = {
    eventId: uuidv7(),
    namespace: "inventory",
    aggregateType: "Stock",
    aggregateId: uuidv7(),
    streamRevision: "1",
    eventNumber: String(offset + 1n),
    eventName: "inventory.stock.received",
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
    payload: { quantity: "1" },
  };
  const value = canonicalJson(envelope);
  return {
    topic: "feed-events",
    partition,
    offset,
    key: partitionKey(envelope),
    value,
    headers: {
      id: envelope.eventId,
      type: envelope.eventName,
      envelopeHash: createHash("sha256").update(value).digest("hex"),
      namespace: envelope.namespace,
      aggregateType: envelope.aggregateType,
      streamRevision: envelope.streamRevision,
    },
  };
}
suite("snapshot feed PostgreSQL model transaction", () => {
  const stack = new EventStoreStack();
  let pool: Pool;
  beforeAll(async () => {
    await stack.start();
    pool = await stack.pool();
    await pool.query(
      "CREATE SCHEMA feed_test; CREATE TABLE feed_test.stock(generation_id uuid,scope text,quantity int NOT NULL,PRIMARY KEY(generation_id,scope))",
    );
  }, 180_000);
  afterAll(async () => {
    await pool?.end();
    await stack.stop();
  }, 60_000);
  it("commits model, inbox, checkpoint and retained feed together, deduplicates retries and resets on generation change", async () => {
    const identity: ProjectionIdentity = {
      name: "stock-feed",
      generationId: uuidv7(),
    };
    const generation = async (id: ProjectionIdentity, status: string) =>
      pool.query(
        "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,$3,clock_timestamp())",
        [id.name, id.generationId, status],
      );
    await generation(identity, "active");
    const cp = new ProjectionCheckpointStore(pool, identity);
    await cp.ensureAtLowWatermark("feed-events", 0, 0n);
    await cp.ensureAtLowWatermark("feed-events", 1, 0n);
    const runner = new ProjectionTransactionRunner(pool, identity, (e) => e);
    const feed = new PostgresSnapshotFeed(pool, identity.name);
    const apply =
      (id: ProjectionIdentity, fail = false) =>
      async (
        client: Parameters<
          Parameters<ProjectionTransactionRunner["process"]>[1]
        >[0],
      ) => {
        await updateProjectionSnapshot(
          client,
          id,
          "warehouse-a",
          async (tx) => {
            const row = await tx.query<{ quantity: number }>(
              "INSERT INTO feed_test.stock(generation_id,scope,quantity) VALUES ($1,'warehouse-a',1) ON CONFLICT(generation_id,scope) DO UPDATE SET quantity=stock.quantity+1 RETURNING quantity",
              [id.generationId],
            );
            return { quantity: row.rows[0]!.quantity };
          },
          2,
        );
        if (fail) throw new Error("fail after feed mutation");
      };
    const first = event(0, 0n);
    const second = event(0, 1n);
    const concurrent = event(1, 0n);
    await runner.process(first, apply(identity));
    const initial = await feed.snapshot("warehouse-a");
    expect(initial?.state).toEqual({ quantity: 1 });
    await expect(runner.process(second, apply(identity, true))).rejects.toThrow(
      "fail after feed mutation",
    );
    expect(await feed.snapshot("warehouse-a")).toEqual(initial);
    expect(await cp.nextOffset("feed-events", 0)).toBe(1n);
    await Promise.all([
      runner.process(second, apply(identity)),
      runner.process(concurrent, apply(identity)),
    ]);
    const page = await feed.readAfter("warehouse-a", initial!.cursor, 10);
    expect(page.type).toBe("changes");
    if (page.type !== "changes") throw new Error("expected changes");
    expect(page.changes.map((change) => change.state)).toEqual([
      { quantity: 2 },
      { quantity: 3 },
    ]);
    const latest = await feed.snapshot("warehouse-a");
    await expect(runner.process(second, apply(identity))).resolves.toBe(
      "duplicate",
    );
    expect(await feed.snapshot("warehouse-a")).toEqual(latest);
    await runner.process(event(0, 2n), apply(identity));
    expect(await feed.readAfter("warehouse-a", initial!.cursor, 10)).toEqual({
      type: "resync",
    });
    expect(await feed.readAfter("warehouse-b", latest!.cursor, 10)).toEqual({
      type: "resync",
    });
    const current = await feed.snapshot("warehouse-a");
    expect(await feed.readAfter("warehouse-a", current!.cursor, 10)).toEqual({
      type: "changes",
      changes: [],
    });
    const rebuilt = { name: identity.name, generationId: uuidv7() };
    await generation(rebuilt, "building");
    const buildingRunner = new ProjectionTransactionRunner(
      pool,
      rebuilt,
      (e) => e,
    );
    await new ProjectionCheckpointStore(pool, rebuilt).ensureAtLowWatermark(
      "feed-events",
      0,
      0n,
    );
    await buildingRunner.process(event(0, 0n), apply(rebuilt));
    expect(await feed.snapshot("warehouse-a")).toEqual(current);
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await client.query(
        "UPDATE projection_runtime.generations SET status='retired' WHERE generation_id=$1",
        [identity.generationId],
      );
      await client.query(
        "UPDATE projection_runtime.generations SET status='active' WHERE generation_id=$1",
        [rebuilt.generationId],
      );
      await client.query("COMMIT");
    } finally {
      client.release();
    }
    expect(await feed.readAfter("warehouse-a", current!.cursor, 10)).toEqual({
      type: "resync",
    });
    expect((await feed.snapshot("warehouse-a"))?.state).toEqual({
      quantity: 1,
    });
  }, 30_000);
});
