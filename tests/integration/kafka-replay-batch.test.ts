import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createHash } from "node:crypto";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import {
  canonicalJson,
  partitionKey,
  uuidv7,
  type StoredEvent,
} from "@event-store/contracts";
import {
  KafkaProjectionRunner,
  ProjectionCheckpointStore,
  ProjectionCrashError,
  ProjectionFailureReporter,
  ProjectionGenerationError,
  ProjectionTransactionRunner,
  type ProjectionHandler,
} from "@event-store/projection-runtime";
import { EventStoreStack } from "../fixtures/event-store-stack.js";
import type { Pool } from "pg";

const suite = process.env.RUN_INTEGRATION === "true" ? describe : describe.skip;
async function eventually(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 60_000;
  while (Date.now() < deadline) {
    if (await check()) return;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error("condition did not become true within 60 seconds");
}

function event(aggregateId: string, revision: number): StoredEvent {
  return {
    eventId: uuidv7(),
    namespace: "inventory",
    aggregateType: "Stock",
    aggregateId,
    streamRevision: String(revision),
    eventNumber: String(revision),
    eventName: "inventory.stock.received",
    schemaVersion: 1,
    occurredAt: "2026-08-04T10:12:18.120Z",
    recordedAt: "2026-08-04T10:12:18.120Z",
    producerService: "synthetic-inventory",
    context: {
      requestId: uuidv7(),
      correlationId: uuidv7(),
      causationId: null,
      actor: { kind: "service", subjectRef: "synthetic-inventory" },
    },
    payload: { quantity: "1" },
  };
}

function kafkaMessage(stored: StoredEvent): KafkaJS.Message {
  const value = canonicalJson(stored);
  return {
    key: partitionKey(stored),
    value,
    headers: {
      id: stored.eventId,
      type: stored.eventName,
      envelopeHash: createHash("sha256").update(value).digest("hex"),
      namespace: stored.namespace,
      aggregateType: stored.aggregateType,
      streamRevision: stored.streamRevision,
    },
  };
}

suite("Kafka replay batch adapter", () => {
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

  it("falls back after a failed batch, skips a proven transaction gap, and resumes after a committed batch", async () => {
    const topic = `event-store.replay.batch-${uuidv7().replaceAll("-", "").slice(-12)}.v1`;
    const identity = { name: "inventory-replay-batch", generationId: uuidv7() };
    const groupId = `replay-batch-${uuidv7()}`;
    const aggregateId = uuidv7();
    const first = Array.from({ length: 32 }, (_, i) =>
      event(aggregateId, i + 1),
    );
    const second = Array.from({ length: 32 }, (_, i) =>
      event(aggregateId, first.length + i + 1),
    );
    const afterCrash = Array.from({ length: 8 }, (_, i) =>
      event(aggregateId, first.length + second.length + i + 1),
    );
    const aborted = event(aggregateId, 1000);
    await pool.query(
      "CREATE SCHEMA replay_batch_adapter_test; CREATE TABLE replay_batch_adapter_test.events(event_id uuid PRIMARY KEY, sequence bigserial)",
    );
    await pool.query(
      "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'building',clock_timestamp())",
      [identity.name, identity.generationId],
    );
    const kafka = new KafkaJS.Kafka({
      kafkaJS: { brokers: [stack.kafkaBroker()] },
    });
    const admin = kafka.admin();
    const producer = kafka.producer({
      kafkaJS: { idempotent: true, acks: -1 },
    });
    const transactional = kafka.producer({
      kafkaJS: {
        idempotent: true,
        transactionalId: `aborted-replay-${uuidv7()}`,
      },
    });
    const checkpoint = new ProjectionCheckpointStore(pool, identity);
    let consumer: KafkaJS.Consumer | undefined;
    const apply: ProjectionHandler = async (client, stored) => {
      await client.query(
        "INSERT INTO replay_batch_adapter_test.events(event_id) VALUES ($1)",
        [stored.eventId],
      );
    };
    function adapter(
      runner: ProjectionTransactionRunner,
      handler = apply,
    ): KafkaProjectionRunner {
      return new KafkaProjectionRunner(
        {
          brokers: [stack.kafkaBroker()],
          groupId,
          topic,
          replayBatch: { maxRecords: 8 },
        },
        runner,
        handler,
        checkpoint,
        new ProjectionFailureReporter(pool, identity),
      );
    }
    async function high(): Promise<bigint> {
      const offset = (
        await admin.fetchTopicOffsets(topic, {
          isolationLevel: KafkaJS.IsolationLevel.READ_COMMITTED,
        })
      )[0]!;
      return BigInt(offset.high);
    }
    async function model(): Promise<string[]> {
      return (
        await pool.query<{ event_id: string }>(
          "SELECT event_id FROM replay_batch_adapter_test.events ORDER BY sequence",
        )
      ).rows.map((row) => row.event_id);
    }
    try {
      await admin.connect();
      await admin.createTopics({
        topics: [
          {
            topic,
            numPartitions: 1,
            replicationFactor: 1,
            configEntries: [{ name: "cleanup.policy", value: "delete" }],
          },
        ],
      });
      await producer.connect();
      // Preload records before consumer assignment so a dense prefix can be fetched.
      await producer.send({ topic, messages: first.map(kafkaMessage) });
      const firstEnd = await high();
      expect(firstEnd).toBe(BigInt(first.length));
      let failEvent: string | undefined;
      let failed = false;
      const firstRunner = new ProjectionTransactionRunner(
        pool,
        identity,
        (stored) => stored,
      );
      const firstOriginal = firstRunner.processBatch.bind(firstRunner);
      const firstSpy = vi
        .spyOn(firstRunner, "processBatch")
        .mockImplementation(async (records, handler, options) => {
          failEvent ??= records[1]?.headers.id;
          return firstOriginal(records, handler, options);
        });
      consumer = await adapter(firstRunner, async (client, stored, signal) => {
        await apply(client, stored, signal);
        if (!failed && stored.eventId === failEvent) {
          failed = true;
          throw new Error("simulated later replay batch handler failure");
        }
      }).start();
      await eventually(
        async () => (await checkpoint.nextOffset(topic, 0)) === firstEnd,
      );
      expect(firstSpy).toHaveBeenCalled();
      expect(failed).toBe(true);
      expect(await model()).toEqual(first.map((stored) => stored.eventId));
      await consumer.disconnect();
      consumer = undefined;

      // Aborted Kafka data and its transaction-control record form a real
      // physical offset gap. The adapter must reseek/prove it, not batch across it.
      await transactional.connect();
      await transactional.transaction();
      await transactional.send({ topic, messages: [kafkaMessage(aborted)] });
      await transactional.abort();
      await producer.send({ topic, messages: second.map(kafkaMessage) });
      const secondEnd = await high();
      expect(secondEnd).toBeGreaterThan(firstEnd + BigInt(second.length));
      let inBatch = false;
      let crashReached = false;
      let crashBoundary: bigint | undefined;
      const crashRunner = new ProjectionTransactionRunner(
        pool,
        identity,
        (stored) => stored,
        {
          hit(point) {
            if (inBatch && !crashReached && point === "after_database_commit") {
              crashReached = true;
              throw new ProjectionCrashError(
                "simulated process termination after replay batch commit",
              );
            }
          },
        },
      );
      const crashOriginal = crashRunner.processBatch.bind(crashRunner);
      const crashSpy = vi
        .spyOn(crashRunner, "processBatch")
        .mockImplementation(async (records, handler, options) => {
          inBatch = true;
          crashBoundary = records.at(-1)!.offset + 1n;
          try {
            return await crashOriginal(records, handler, options);
          } finally {
            inBatch = false;
          }
        });
      consumer = await adapter(crashRunner).start();
      await eventually(
        async () =>
          crashReached &&
          consumer!
            .paused()
            .some(
              (assignment) =>
                assignment.topic === topic && assignment.partitions.includes(0),
            ),
      );
      expect(crashSpy).toHaveBeenCalled();
      const committedAfterCrash = (await checkpoint.nextOffset(topic, 0))!;
      // Check the exact batch commit boundary, not how many records the broker
      // happened to coalesce into a fetch. No acknowledgement may follow the
      // simulated process termination.
      expect(committedAfterCrash).toBe(crashBoundary);
      expect(committedAfterCrash).toBeGreaterThan(firstEnd);
      expect(committedAfterCrash).toBeLessThanOrEqual(secondEnd);
      const kafkaBeforeRestart = await admin.fetchOffsets({
        groupId,
        topics: [topic],
      });
      expect(BigInt(kafkaBeforeRestart[0]!.partitions[0]!.offset)).toBeLessThan(
        committedAfterCrash,
      );
      const committedModel = await model();
      // Always create a pending tail after the crash. This tests that even a
      // client which dispatches another callback cannot advance the failed
      // adapter, including when the crash batch ended the preloaded wave.
      await producer.send({ topic, messages: afterCrash.map(kafkaMessage) });
      const finalEnd = await high();
      expect(committedAfterCrash).toBeLessThan(finalEnd);
      await new Promise((resolve) => setTimeout(resolve, 500));
      expect(await checkpoint.nextOffset(topic, 0)).toBe(committedAfterCrash);
      expect(await model()).toEqual(committedModel);
      await consumer.disconnect();
      consumer = undefined;

      consumer = await adapter(
        new ProjectionTransactionRunner(pool, identity, (stored) => stored),
      ).start();
      await eventually(
        async () => (await checkpoint.nextOffset(topic, 0)) === finalEnd,
      );
      expect(await model()).toEqual(
        [...first, ...second, ...afterCrash].map((stored) => stored.eventId),
      );
      expect((await model()).includes(aborted.eventId)).toBe(false);
      expect(
        (
          await pool.query<{ count: number }>(
            "SELECT count(*)::int AS count FROM projection_runtime.failures WHERE projection_name=$1 AND generation_id=$2",
            [identity.name, identity.generationId],
          )
        ).rows[0]?.count,
      ).toBe(0);
      expect(
        (
          await pool.query<{ status: string }>(
            "SELECT status FROM projection_runtime.generations WHERE projection_name=$1 AND generation_id=$2",
            [identity.name, identity.generationId],
          )
        ).rows[0]?.status,
      ).toBe("building");
      await consumer.disconnect();
      consumer = undefined;

      // A retired generation may not be reopened as a replay worker.
      await pool.query(
        "UPDATE projection_runtime.generations SET status='retired' WHERE projection_name=$1 AND generation_id=$2",
        [identity.name, identity.generationId],
      );
      await expect(
        adapter(
          new ProjectionTransactionRunner(pool, identity, (stored) => stored),
        ).start(),
      ).rejects.toBeInstanceOf(ProjectionGenerationError);
    } finally {
      await consumer?.disconnect().catch(() => undefined);
      await transactional.disconnect().catch(() => undefined);
      await producer.disconnect().catch(() => undefined);
      await admin.disconnect().catch(() => undefined);
    }
  }, 180_000);
});
