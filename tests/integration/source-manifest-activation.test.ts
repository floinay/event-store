import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createHash } from "node:crypto";
import { z } from "zod";
import { uuidv7 } from "@event-store/contracts";
import { PostgresEventStore } from "@event-store/postgres-store";
import {
  captureSourceManifest,
  createSharedKafkaProjectionRunner,
  defineEventRoute,
  ProjectionCheckpointStore,
  ProjectionTransactionRunner,
  SourceBackfill,
  TypedProjectionDispatcher,
  type ProjectionIdentity,
} from "@event-store/projection-runtime";
import { ReplayCoordinator } from "@event-store/replay";
import { EventStoreStack } from "../fixtures/event-store-stack.js";
import type { Pool } from "pg";
import type { KafkaJS } from "@confluentinc/kafka-javascript";
const suite = process.env.RUN_INTEGRATION === "true" ? describe : describe.skip;
async function eventually(check: () => Promise<boolean>) {
  const deadline = Date.now() + 60_000;
  while (Date.now() < deadline) {
    if (await check()) return;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error("source generation live catch-up timed out");
}
const namespace = "source-demo";
const clusterEpoch = "isolated-verified-test-epoch";
suite("fenced source manifest activation", () => {
  const stack = new EventStoreStack();
  let pool: Pool;
  let source: PostgresEventStore;
  let coordinator: ReplayCoordinator;
  beforeAll(async () => {
    await stack.start({ cdc: true });
    pool = await stack.pool();
    source = new PostgresEventStore(pool);
    coordinator = new ReplayCoordinator(
      pool,
      stack.connectUrl,
      [stack.kafkaBroker()],
      1,
    );
  }, 180_000);
  afterAll(async () => {
    await pool?.end();
    await stack.stop();
  }, 60_000);
  it("refuses incomplete or stale source proof, seeds epoch and live offsets atomically, then delivers post-switch events", async () => {
    const old = { name: "source-activation", generationId: uuidv7() };
    const stale = { name: old.name, generationId: uuidv7() };
    const rebuilt = { name: old.name, generationId: uuidv7() };
    const id = (i: ProjectionIdentity) => ({
      projectionName: i.name,
      generationId: i.generationId,
    });
    await pool.query(
      "CREATE SCHEMA source_activation_test; CREATE TABLE source_activation_test.rows(generation_id uuid,event_id uuid,quantity int,PRIMARY KEY(generation_id,event_id))",
    );
    await pool.query(
      "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'active',clock_timestamp())",
      [old.name, old.generationId],
    );
    const append = async (quantity: number, scope = namespace) => {
      const requestId = uuidv7();
      return source.append({
        producerService: "synthetic-inventory",
        namespace: scope,
        aggregateType: "Stock",
        aggregateId: uuidv7(),
        requestId,
        expectedRevision: { kind: "no_stream" },
        context: {
          requestId,
          correlationId: uuidv7(),
          causationId: null,
          actor: { kind: "service", subjectRef: "synthetic-inventory" },
        },
        events: [
          {
            eventName: "source.stock.received",
            schemaVersion: 1,
            occurredAt: "2026-08-04T10:12:18.120Z",
            payload: { quantity },
          },
        ],
      });
    };
    function dispatcher(identity: ProjectionIdentity) {
      return new TypedProjectionDispatcher([
        defineEventRoute(
          {
            namespace,
            aggregateType: "Stock",
            eventName: "source.stock.received",
            schemaVersion: 1,
          },
          z.strictObject({ quantity: z.int() }),
          async (client, event) => {
            await client.query(
              "INSERT INTO source_activation_test.rows VALUES ($1,$2,$3)",
              [identity.generationId, event.eventId, event.payload.quantity],
            );
          },
        ),
      ]);
    }
    function backfill(identity: ProjectionIdentity) {
      return new SourceBackfill(
        pool,
        new ProjectionTransactionRunner(pool, identity, (e) => e),
        dispatcher(identity).namespaceHandler(namespace, "bootstrap"),
        { pageSize: 1 },
      );
    }
    const sum = async (sql: string, args: string[]) =>
      createHash("sha256")
        .update(JSON.stringify((await pool.query(sql, args)).rows))
        .digest("hex");
    const verify = (identity: ProjectionIdentity) => ({
      namespace,
      liveClusterEpoch: clusterEpoch,
      checksums: async () => ({
        expected: await sum(
          "SELECT event_id::text,(event_envelope->'payload'->>'quantity')::int AS quantity FROM event_store.events WHERE namespace=$1 ORDER BY event_id",
          [namespace],
        ),
        actual: await sum(
          "SELECT event_id::text,quantity FROM source_activation_test.rows WHERE generation_id=$1 ORDER BY event_id",
          [identity.generationId],
        ),
      }),
    });
    const active = async () =>
      (
        await pool.query<{ generation_id: string }>(
          "SELECT generation_id::text FROM projection_runtime.generations WHERE projection_name=$1 AND status='active'",
          [old.name],
        )
      ).rows[0]?.generation_id;
    await append(1);
    await append(2);
    await append(99, "elsewhere");
    await coordinator.createGeneration(id(stale));
    await captureSourceManifest(pool, stale, namespace);
    await expect(
      coordinator.activateSourceManifest(id(stale), verify(stale)),
    ).rejects.toThrow("not ready");
    const staleRuntime = backfill(stale);
    await staleRuntime.runPage();
    expect((await staleRuntime.runPage()).ready).toBe(true);
    await append(3);
    await expect(
      coordinator.activateSourceManifest(id(stale), verify(stale)),
    ).rejects.toThrow("reconciliation incomplete");
    expect(await active()).toBe(old.generationId);
    await coordinator.createGeneration(id(rebuilt));
    await captureSourceManifest(pool, rebuilt, namespace);
    const runtime = backfill(rebuilt);
    expect((await runtime.runPage()).ready).toBe(false);
    expect((await runtime.runPage()).ready).toBe(false);
    expect((await runtime.runPage()).ready).toBe(true);
    // A valid inbox row with modified canonical hash must not activate.
    const entry = (
      await pool.query<{ event_id: string; envelope_sha256: string }>(
        "SELECT event_id::text,envelope_sha256 FROM projection_runtime.inbox WHERE projection_name=$1 AND generation_id=$2 ORDER BY kafka_offset LIMIT 1",
        [rebuilt.name, rebuilt.generationId],
      )
    ).rows[0]!;
    await pool.query(
      "UPDATE projection_runtime.inbox SET envelope_sha256=$1 WHERE projection_name=$2 AND generation_id=$3 AND event_id=$4",
      ["0".repeat(64), rebuilt.name, rebuilt.generationId, entry.event_id],
    );
    await expect(
      coordinator.activateSourceManifest(id(rebuilt), verify(rebuilt)),
    ).rejects.toThrow("reconciliation incomplete");
    await pool.query(
      "UPDATE projection_runtime.inbox SET envelope_sha256=$1 WHERE projection_name=$2 AND generation_id=$3 AND event_id=$4",
      [
        entry.envelope_sha256,
        rebuilt.name,
        rebuilt.generationId,
        entry.event_id,
      ],
    );
    await expect(
      coordinator.activateSourceManifest(id(rebuilt), {
        ...verify(rebuilt),
        checksums: async () => ({ expected: "one", actual: "two" }),
      }),
    ).rejects.toThrow("checksum differs");
    expect(await active()).toBe(old.generationId);
    expect(
      (
        await pool.query(
          "SELECT * FROM projection_runtime.transport_epochs WHERE projection_name=$1 AND generation_id=$2",
          [rebuilt.name, rebuilt.generationId],
        )
      ).rowCount,
    ).toBe(0);
    await coordinator.activateSourceManifest(id(rebuilt), verify(rebuilt));
    expect(await active()).toBe(rebuilt.generationId);
    expect(
      (
        await pool.query(
          "SELECT status FROM projection_runtime.generations WHERE projection_name=$1 AND generation_id=$2",
          [old.name, old.generationId],
        )
      ).rows,
    ).toEqual([{ status: "retired" }]);
    expect(
      (
        await pool.query(
          "SELECT * FROM projection_runtime.checkpoints WHERE projection_name=$1 AND generation_id=$2 AND topic_name='event-store.events.v1'",
          [rebuilt.name, rebuilt.generationId],
        )
      ).rowCount,
    ).toBe(24);
    expect(
      (
        await pool.query(
          "SELECT cluster_epoch FROM projection_runtime.transport_epochs WHERE projection_name=$1 AND generation_id=$2",
          [rebuilt.name, rebuilt.generationId],
        )
      ).rows,
    ).toEqual([{ cluster_epoch: clusterEpoch }]);
    let consumer: KafkaJS.Consumer | undefined;
    try {
      const adapter = await createSharedKafkaProjectionRunner(
        pool,
        {
          brokers: [stack.kafkaBroker()],
          groupId: `source-live-${uuidv7()}`,
          topic: "event-store.events.v1",
          clusterEpoch,
          deliveryIdentity: { name: "source-delivery", generationId: uuidv7() },
        },
        [
          {
            runner: new ProjectionTransactionRunner(pool, rebuilt, (e) => e),
            checkpoint: new ProjectionCheckpointStore(pool, rebuilt),
            apply: dispatcher(rebuilt).namespaceHandler(namespace),
          },
        ],
      );
      consumer = await adapter.start();
      await append(4);
      await append(98, "elsewhere");
      await eventually(
        async () =>
          (
            await pool.query(
              "SELECT * FROM source_activation_test.rows WHERE generation_id=$1",
              [rebuilt.generationId],
            )
          ).rowCount === 4,
      );
      expect(
        (
          await pool.query(
            "SELECT quantity FROM source_activation_test.rows WHERE generation_id=$1 ORDER BY quantity",
            [rebuilt.generationId],
          )
        ).rows,
      ).toEqual([
        { quantity: 1 },
        { quantity: 2 },
        { quantity: 3 },
        { quantity: 4 },
      ]);
    } finally {
      await consumer?.disconnect().catch(() => undefined);
    }
  }, 120_000);
});
