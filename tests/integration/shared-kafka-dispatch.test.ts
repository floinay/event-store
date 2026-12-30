import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createHash } from "node:crypto";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import {
  canonicalJson,
  partitionKey,
  uuidv7,
  type StoredEvent,
} from "@event-store/contracts";
import {
  bindProjectionTransportEpoch,
  createSharedKafkaProjectionRunner,
  ProjectionCheckpointStore,
  ProjectionTransactionRunner,
  ProjectionTransportEpochError,
  TypedProjectionDispatcher,
  defineEventRoute,
  type ProjectionIdentity,
} from "@event-store/projection-runtime";
import { EventStoreStack } from "../fixtures/event-store-stack.js";
import { inventoryFixture } from "../../examples/inventory/src/fixture.js";
import type { Pool } from "pg";
import { z } from "zod";
const suite = process.env.RUN_INTEGRATION === "true" ? describe : describe.skip;
async function eventually(check: () => Promise<boolean>) {
  const deadline = Date.now() + 60_000;
  while (Date.now() < deadline) {
    if (await check()) return;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error("shared adapter did not finish");
}
function kafkaMessage(event: StoredEvent): KafkaJS.Message {
  const value = canonicalJson(event);
  return {
    key: partitionKey(event),
    value,
    headers: {
      id: event.eventId,
      type: event.eventName,
      namespace: event.namespace,
      aggregateType: event.aggregateType,
      streamRevision: event.streamRevision,
      envelopeHash: createHash("sha256").update(value).digest("hex"),
    },
  };
}
suite("shared Kafka delivery adapter", () => {
  const stack = new EventStoreStack();
  let pool: Pool;
  beforeAll(async () => {
    await stack.start({ cdc: true });
    pool = await stack.pool();
  }, 180_000);
  afterAll(async () => {
    await pool?.end();
    await stack.stop();
  }, 60_000);
  it("runs two independent typed projections on one consumer, retries partial fanout and fences epochs/membership", async () => {
    const topic = `event-store.shared.${uuidv7().replaceAll("-", "").slice(-12)}.v1`;
    const groupId = `shared-${uuidv7()}`;
    const first = { name: "shared-inventory-first", generationId: uuidv7() };
    const second = { name: "shared-inventory-second", generationId: uuidv7() };
    const deliveryIdentity = {
      name: "shared-inventory-delivery",
      generationId: uuidv7(),
    };
    const clusterEpoch = "isolated-test-cluster";
    const createGeneration = async (id: ProjectionIdentity) =>
      pool.query(
        "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'active',clock_timestamp())",
        [id.name, id.generationId],
      );
    await createGeneration(first);
    await createGeneration(second);
    await pool.query(
      "CREATE SCHEMA shared_projection_test; CREATE TABLE shared_projection_test.applied(generation_id uuid,event_id uuid,PRIMARY KEY(generation_id,event_id))",
    );
    const kafka = new KafkaJS.Kafka({
      kafkaJS: { brokers: [stack.kafkaBroker()] },
    });
    const admin = kafka.admin();
    const producer = kafka.producer({
      kafkaJS: { idempotent: true, acks: -1 },
    });
    let consumer: KafkaJS.Consumer | undefined;
    let transient = true;
    function target(identity: ProjectionIdentity) {
      const dispatcher = new TypedProjectionDispatcher([
        defineEventRoute(
          {
            namespace: "inventory",
            aggregateType: "StockItem",
            eventName: "inventory.stock.received",
            schemaVersion: 1,
          },
          z.strictObject({ units: z.string() }),
          async (client, event) => {
            await client.query(
              "INSERT INTO shared_projection_test.applied VALUES ($1,$2)",
              [identity.generationId, event.eventId],
            );
            if (identity === second && transient) {
              transient = false;
              throw new Error("later target transient failure");
            }
          },
        ),
      ]);
      return {
        runner: new ProjectionTransactionRunner(
          pool,
          identity,
          (event) => event,
        ),
        checkpoint: new ProjectionCheckpointStore(pool, identity),
        apply: dispatcher.handler(),
      };
    }
    const targets = [target(first), target(second)];
    const config = {
      brokers: [stack.kafkaBroker()],
      groupId,
      topic,
      clusterEpoch,
      deliveryIdentity,
    };
    const fixture = inventoryFixture();
    const accepted = fixture[0]!;
    const unrelated = fixture[2]!;
    try {
      await admin.connect();
      await admin.createTopics({
        topics: [{ topic, numPartitions: 1, replicationFactor: 1 }],
      });
      await producer.connect();
      await producer.send({
        topic,
        messages: [kafkaMessage(accepted), kafkaMessage(unrelated)],
      });
      const adapter = await createSharedKafkaProjectionRunner(
        pool,
        config,
        targets,
      );
      await expect(
        createSharedKafkaProjectionRunner(pool, config, [targets[0]!]),
      ).rejects.toBeInstanceOf(ProjectionTransportEpochError);
      consumer = await adapter.start();
      await eventually(
        async () =>
          (await targets[0]!.checkpoint.nextOffset(topic, 0)) === 2n &&
          (await targets[1]!.checkpoint.nextOffset(topic, 0)) === 2n,
      );
      const applied = (
        await pool.query<{ generation_id: string; event_id: string }>(
          "SELECT generation_id::text,event_id::text FROM shared_projection_test.applied ORDER BY generation_id",
        )
      ).rows;
      expect(applied).toEqual(
        [first.generationId, second.generationId]
          .sort()
          .map((generation_id) => ({
            generation_id,
            event_id: accepted.eventId,
          })),
      );
      expect(
        (
          await pool.query(
            "SELECT * FROM projection_runtime.inbox WHERE projection_name IN ($1,$2)",
            [first.name, second.name],
          )
        ).rowCount,
      ).toBe(4);
      expect(transient).toBe(false);
      await consumer.disconnect();
      consumer = undefined;
      await expect(
        bindProjectionTransportEpoch(pool, first, topic, "wrong-cluster"),
      ).rejects.toBeInstanceOf(ProjectionTransportEpochError);
      const unbound = { name: "legacy-unbound", generationId: uuidv7() };
      await createGeneration(unbound);
      await new ProjectionCheckpointStore(pool, unbound).ensureAtLowWatermark(
        topic,
        0,
        0n,
      );
      await expect(
        bindProjectionTransportEpoch(pool, unbound, topic, clusterEpoch),
      ).rejects.toThrow("no verified transport epoch");
    } finally {
      await consumer?.disconnect().catch(() => undefined);
      await producer.disconnect().catch(() => undefined);
      await admin.disconnect().catch(() => undefined);
    }
  }, 120_000);
  it("does not acknowledge or dispatch past a permanent failed member even after DLQ publication", async () => {
    const topic = `event-store.shared-poison.${uuidv7().replaceAll("-", "").slice(-12)}`;
    const groupId = `shared-poison-${uuidv7()}`;
    const deliveryIdentity = {
      name: "shared-poison-delivery",
      generationId: uuidv7(),
    };
    const ids = ["before", "failing", "after"].map((name) => ({
      name: `shared-poison-${name}`,
      generationId: uuidv7(),
    }));
    for (const id of ids)
      await pool.query(
        "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'active',clock_timestamp())",
        [id.name, id.generationId],
      );
    await pool.query(
      "CREATE SCHEMA shared_poison_test;CREATE TABLE shared_poison_test.applied(generation_id uuid,event_id uuid,PRIMARY KEY(generation_id,event_id))",
    );
    const original = inventoryFixture()[0]!;
    const events = [1, 2, 3].map((index) => ({
      ...original,
      eventId: uuidv7(),
      streamRevision: String(index),
      eventNumber: String(index),
    }));
    const poisonId = events[1]!.eventId;
    let broken = true;
    const targets = ids.map((identity, index) => ({
      runner: new ProjectionTransactionRunner(pool, identity, (event) => event),
      checkpoint: new ProjectionCheckpointStore(pool, identity),
      apply: new TypedProjectionDispatcher([
        defineEventRoute(
          {
            namespace: "inventory",
            aggregateType: "StockItem",
            eventName: "inventory.stock.received",
            schemaVersion: 1,
          },
          z.strictObject({ units: z.string() }),
          async (client, event) => {
            await client.query(
              "INSERT INTO shared_poison_test.applied VALUES ($1,$2)",
              [identity.generationId, event.eventId],
            );
            if (index === 1 && broken && event.eventId === poisonId)
              throw new Error("permanent shared poison");
          },
        ),
      ]).handler(),
    }));
    const config = {
      brokers: [stack.kafkaBroker()],
      groupId,
      topic,
      clusterEpoch: "isolated-test-cluster",
      deliveryIdentity,
    };
    const kafka = new KafkaJS.Kafka({
      kafkaJS: { brokers: [stack.kafkaBroker()] },
    });
    const admin = kafka.admin();
    const producer = kafka.producer({
      kafkaJS: { idempotent: true, acks: -1 },
    });
    let consumer: KafkaJS.Consumer | undefined;
    try {
      await admin.connect();
      await admin.createTopics({
        topics: [{ topic, numPartitions: 1, replicationFactor: 1 }],
      });
      await producer.connect();
      await producer.send({ topic, messages: events.map(kafkaMessage) });
      consumer = await (
        await createSharedKafkaProjectionRunner(pool, config, targets)
      ).start();
      await eventually(
        async () =>
          (
            await pool.query(
              "SELECT * FROM projection_runtime.failures WHERE projection_name=$1 AND generation_id=$2 AND kafka_offset=1 AND attempt_count=8 AND dlq_published_at IS NOT NULL",
              [deliveryIdentity.name, deliveryIdentity.generationId],
            )
          ).rowCount === 1,
      );
      const positions = await Promise.all(
        targets.map((target) => target.checkpoint.nextOffset(topic, 0)),
      );
      expect(positions).toEqual([2n, 1n, 1n]);
      const offsets = await admin.fetchOffsets({ groupId, topics: [topic] });
      expect(offsets[0]?.partitions[0]?.offset).toBe("1");
      expect(
        (
          await pool.query(
            "SELECT * FROM shared_poison_test.applied WHERE event_id=$1",
            [events[2]!.eventId],
          )
        ).rowCount,
      ).toBe(0);
      await consumer.disconnect();
      consumer = undefined;
      broken = false;
      consumer = await (
        await createSharedKafkaProjectionRunner(pool, config, targets)
      ).start();
      await eventually(
        async () =>
          (await pool.query("SELECT * FROM shared_poison_test.applied"))
            .rowCount === 9,
      );
      expect(
        await Promise.all(
          targets.map((target) => target.checkpoint.nextOffset(topic, 0)),
        ),
      ).toEqual([3n, 3n, 3n]);
    } finally {
      await consumer?.disconnect().catch(() => undefined);
      await producer.disconnect().catch(() => undefined);
      await admin.disconnect().catch(() => undefined);
    }
  }, 150_000);
  it("reads an exact PostgreSQL shared minimum, preserving missing members and bigint offsets", async () => {
    const ids = ["minimum-a", "minimum-b", "minimum-c"].map((name) => ({
      name,
      generationId: uuidv7(),
    }));
    const topic = "synthetic-minimum-only";
    for (const id of ids)
      await pool.query(
        "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'active',clock_timestamp())",
        [id.name, id.generationId],
      );
    const stores = ids.map((id) => new ProjectionCheckpointStore(pool, id));
    await stores[0]!.ensureAtLowWatermark(topic, 0, 9007199254740995n);
    await stores[1]!.ensureAtLowWatermark(topic, 0, 9007199254740993n);
    expect(
      await ProjectionCheckpointStore.minimumNextOffset(stores, topic, 0),
    ).toBeUndefined();
    await stores[2]!.ensureAtLowWatermark(topic, 0, 9007199254740994n);
    expect(
      await ProjectionCheckpointStore.minimumNextOffset(stores, topic, 0),
    ).toBe(9007199254740993n);
  });
});
