import { KafkaJS } from "@confluentinc/kafka-javascript";
import type {
  ConsumedRecord,
  ProjectionCrashBarrier,
  ProjectionCheckpointStore,
  ProjectionFailureReporter,
  ProjectionHandler,
  ProjectionMetrics,
  ProjectionTransactionRunner,
} from "./index.js";
import {
  ProjectionCrashError,
  ProjectionGenerationError,
  ProjectionRebalanceError,
  projectionRetryDelaysMs,
} from "./index.js";
import {
  isProjectionControlError,
  replayBatchLimits,
  selectReplayBatch,
  tryReplayBatch,
  type KafkaReplayBatchOptions,
} from "./replay-batching.js";

export interface KafkaProjectionConfig {
  brokers: string[];
  groupId: string;
  topic: string;
  /** Override only when a deployment needs a compatible group assignor. */
  partitionAssignors?: KafkaJS.PartitionAssignors[];
  /** Opt-in bounded replay batches for a dedicated topic and building generation. */
  replayBatch?: KafkaReplayBatchOptions;
  /** Live handoff mode: writes are fenced when the generation is retired. */
  requireActiveGeneration?: boolean;
}

function toConsumedRecord(
  topic: string,
  partition: number,
  message: KafkaJS.KafkaMessage,
): ConsumedRecord {
  return {
    topic,
    partition,
    offset: BigInt(message.offset),
    key: message.key?.toString() ?? "",
    headers: Object.fromEntries(
      Object.entries(message.headers ?? {}).map(([key, value]) => [
        key,
        Array.isArray(value) ? value[0]?.toString() : value?.toString(),
      ]),
    ),
    value: message.value ?? Buffer.alloc(0),
  };
}

function rawEnvelope(value: Buffer | null): unknown {
  if (value === null) return { rawBase64: null };
  try {
    return JSON.parse(value.toString());
  } catch {
    return { rawBase64: value.toString("base64") };
  }
}

function wait(milliseconds: number, signal?: AbortSignal): Promise<void> {
  if (signal === undefined)
    return new Promise((resolve) => setTimeout(resolve, milliseconds));
  return new Promise((resolve, reject) => {
    const onAbort = (): void => {
      clearTimeout(timeout);
      reject(new ProjectionRebalanceError("projection consumer disconnected"));
    };
    const timeout = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, milliseconds);
    if (signal.aborted) onAbort();
    else signal.addEventListener("abort", onAbort, { once: true });
  });
}

async function withHeartbeats<T>(
  work: () => Promise<T>,
  heartbeat: () => Promise<void>,
): Promise<T> {
  let finished = false;
  let stopPulse!: () => void;
  const stopped = new Promise<void>((resolve) => {
    stopPulse = resolve;
  });
  let heartbeatError: unknown;
  const pulse = (async () => {
    while (!finished) {
      await Promise.race([wait(1_000), stopped]);
      if (!finished) {
        try {
          await heartbeat();
        } catch (error) {
          heartbeatError = error;
          return;
        }
      }
    }
  })();
  try {
    const result = await work();
    if (heartbeatError !== undefined) throw heartbeatError;
    return result;
  } finally {
    finished = true;
    stopPulse();
    await pulse;
  }
}

/** KafkaJS-compatible adapter with manual, post-transaction offset commits. */
export class KafkaProjectionRunner {
  constructor(
    private readonly config: KafkaProjectionConfig,
    private readonly transactionRunner: Pick<
      ProjectionTransactionRunner,
      "projectionIdentity" | "process" | "processBatch"
    >,
    private readonly apply: ProjectionHandler,
    private readonly checkpointStore: Pick<
      ProjectionCheckpointStore,
      | "projectionIdentity"
      | "assertGeneration"
      | "ensureAtLowWatermark"
      | "nextOffset"
    >,
    private readonly failureReporter: ProjectionFailureReporter,
    private readonly dlqTopic = "event-store.projection-dlq.v1",
    private readonly crashBarrier?: ProjectionCrashBarrier,
    private readonly metrics?: ProjectionMetrics,
  ) {}

  async start(): Promise<KafkaJS.Consumer> {
    const replayLimits =
      this.config.replayBatch === undefined
        ? undefined
        : replayBatchLimits(this.config.replayBatch);
    if (replayLimits !== undefined && this.config.requireActiveGeneration)
      throw new Error(
        "replay and active generation modes are mutually exclusive",
      );
    if (replayLimits !== undefined || this.config.requireActiveGeneration) {
      const runner = this.transactionRunner.projectionIdentity;
      const checkpoint = this.checkpointStore.projectionIdentity;
      if (
        runner.name !== checkpoint.name ||
        runner.generationId !== checkpoint.generationId
      )
        throw new ProjectionGenerationError(
          "replay runner and checkpoint identity must match",
        );
      await this.checkpointStore.assertGeneration(
        replayLimits !== undefined ? "building" : "active",
      );
    }
    const lifecycleAbort = new AbortController();
    const kafka = new KafkaJS.Kafka({
      kafkaJS: { brokers: this.config.brokers },
    });
    const consumer = kafka.consumer({
      // No group offset must choose an implicit earliest/latest position.
      // `alignAssignment()` commits and seeks the durable PostgreSQL
      // checkpoint before it resolves the eachBatch gate.
      "auto.offset.reset": "error",
      kafkaJS: {
        groupId: this.config.groupId,
        autoCommit: false,
        readUncommitted: false,
        allowAutoTopicCreation: false,
        minBytes: 1,
        maxWaitTimeInMs: 20,
        sessionTimeout: 30_000,
        heartbeatInterval: 3_000,
        partitionAssignors: this.config.partitionAssignors ?? [
          KafkaJS.PartitionAssignors.cooperativeSticky,
        ],
      },
    });
    const producer = kafka.producer({
      kafkaJS: { idempotent: true, acks: -1 },
    });
    const admin = kafka.admin();
    await producer.connect();
    await admin.connect();
    // librdkafka applies auto.offset.reset before the normal consumer exposes
    // its assignment. Bootstrap the group once without invoking a projection
    // handler, committing the database checkpoint for every partition. The
    // actual consumer below can therefore fail closed on any later missing or
    // out-of-range group offset.
    const bootstrap = kafka.consumer({
      "auto.offset.reset": "earliest",
      kafkaJS: {
        groupId: this.config.groupId,
        autoCommit: false,
        fromBeginning: true,
        readUncommitted: false,
        allowAutoTopicCreation: false,
        sessionTimeout: 30_000,
        heartbeatInterval: 3_000,
        partitionAssignors: this.config.partitionAssignors ?? [
          KafkaJS.PartitionAssignors.cooperativeSticky,
        ],
      },
    });
    try {
      await bootstrap.connect();
      await bootstrap.subscribe({ topics: [this.config.topic], replace: true });
      await bootstrap.run({
        eachBatchAutoResolve: false,
        eachBatch: async () => undefined,
      });
      const bootstrapDeadline = Date.now() + 30_000;
      while (bootstrap.assignment().length === 0) {
        if (Date.now() >= bootstrapDeadline)
          throw new Error(
            "Kafka bootstrap consumer did not receive a partition assignment",
          );
        await wait(20);
      }
      const topicOffsets = await admin.fetchTopicOffsets(this.config.topic, {
        isolationLevel: KafkaJS.IsolationLevel.READ_COMMITTED,
      });
      await Promise.all(
        bootstrap
          .assignment()
          .filter((assignment) => assignment.topic === this.config.topic)
          .map(async (assignment) => {
            const low = topicOffsets.find(
              (offset) => offset.partition === assignment.partition,
            )?.low;
            if (low === undefined)
              throw new Error(
                `Kafka low watermark is unavailable for ${assignment.topic}/${assignment.partition}`,
              );
            const expected = await this.checkpointStore.ensureAtLowWatermark(
              assignment.topic,
              assignment.partition,
              BigInt(low),
              { requireReplayBeginning: replayLimits !== undefined },
            );
            await bootstrap.commitOffsets([
              {
                topic: assignment.topic,
                partition: assignment.partition,
                offset: expected.toString(),
              },
            ]);
          }),
      );
    } catch (error) {
      // A replay whose retained prefix has disappeared must fail startup
      // without leaving our producer or admin clients connected.
      await producer.disconnect().catch(() => undefined);
      await admin.disconnect().catch(() => undefined);
      throw error;
    } finally {
      await bootstrap.disconnect().catch(() => undefined);
    }
    await consumer.connect();
    await consumer.subscribe({ topics: [this.config.topic], replace: true });
    let resolveAssigned!: () => void;
    let rejectAssigned!: (error: unknown) => void;
    const assigned = new Promise<void>((resolve, reject) => {
      resolveAssigned = resolve;
      rejectAssigned = reject;
    });
    // Startup can fail before eachBatch begins awaiting this gate. Keep the
    // original rejected promise for an active batch, but mark that early
    // rejection handled so a retention refusal is not an unhandled process
    // rejection.
    void assigned.catch(() => undefined);
    const expectedOffsets = new Map<string, bigint>();
    const readCommittedGapAttempts = new Set<string>();
    const alignPartition = async (assignment: {
      topic: string;
      partition: number;
    }): Promise<bigint> => {
      const offsets = await admin.fetchTopicOffsets(assignment.topic, {
        isolationLevel: KafkaJS.IsolationLevel.READ_COMMITTED,
      });
      const low = offsets.find(
        (offset) => offset.partition === assignment.partition,
      )?.low;
      if (low === undefined)
        throw new Error(
          `Kafka low watermark is unavailable for ${assignment.topic}/${assignment.partition}`,
        );
      const expected = await this.checkpointStore.ensureAtLowWatermark(
        assignment.topic,
        assignment.partition,
        BigInt(low),
        { requireReplayBeginning: replayLimits !== undefined },
      );
      expectedOffsets.set(
        `${assignment.topic}/${assignment.partition}`,
        expected,
      );
      // A previous process can have committed Kafka farther than its durable
      // PostgreSQL checkpoint. Reset the group to the database source of truth
      // before seeking, so a re-assignment cannot skip a durable record.
      await consumer.commitOffsets([
        {
          topic: assignment.topic,
          partition: assignment.partition,
          offset: expected.toString(),
        },
      ]);
      consumer.seek({
        topic: assignment.topic,
        partition: assignment.partition,
        offset: expected.toString(),
      });
      return expected;
    };
    const alignAssignment = async (): Promise<void> => {
      const assignments = consumer
        .assignment()
        .filter((assignment) => assignment.topic === this.config.topic);
      if (assignments.length === 0) return;
      await Promise.all(
        assignments.map((assignment) => alignPartition(assignment)),
      );
    };
    const handleBatch: KafkaJS.EachBatchHandler = async ({
      batch,
      pause,
      heartbeat,
      isRunning,
      isStale,
      resolveOffset,
    }) => {
      const topic = batch.topic;
      const partition = batch.partition;
      const assertCurrentAssignment = (): void => {
        if (lifecycleAbort.signal.aborted)
          throw new ProjectionRebalanceError(
            "projection consumer disconnected",
          );
        if (!isRunning() || isStale())
          throw new ProjectionRebalanceError(
            `projection assignment was revoked for ${topic}/${partition}`,
          );
      };
      await assigned;
      // `alignAssignment()` seeks to the durable PostgreSQL checkpoint.
      // Kafka marks any batch fetched before that seek stale. It has not
      // run a handler, so discarding it lets the post-seek batch resume at
      // the authoritative offset without manufacturing a rebalance error.
      if (!isRunning() || isStale()) return;
      const withAssignment = async <T>(
        work: (signal: AbortSignal) => Promise<T>,
      ): Promise<T> => {
        assertCurrentAssignment();
        const assignmentAbort = new AbortController();
        const assignmentWatcher = setInterval(() => {
          if (lifecycleAbort.signal.aborted || !isRunning() || isStale())
            assignmentAbort.abort();
        }, 50);
        return withHeartbeats(
          () => work(assignmentAbort.signal),
          heartbeat,
        ).finally(() => clearInterval(assignmentWatcher));
      };
      const commitProcessed = async (
        nextOffset: bigint,
        messages: readonly KafkaJS.KafkaMessage[],
      ): Promise<void> => {
        let failure: unknown;
        for (const commitDelay of projectionRetryDelaysMs) {
          assertCurrentAssignment();
          try {
            await this.crashBarrier?.hit("before_kafka_offset_commit");
            await consumer.commitOffsets([
              { topic, partition, offset: nextOffset.toString() },
            ]);
            expectedOffsets.set(`${topic}/${partition}`, nextOffset);
            for (const message of messages) resolveOffset(message.offset);
            await this.crashBarrier?.hit("after_kafka_offset_commit");
            return;
          } catch (error) {
            if (isProjectionControlError(error)) throw error;
            failure = error;
            await withHeartbeats(
              () => wait(commitDelay, lifecycleAbort.signal),
              heartbeat,
            );
          }
        }
        // DB progress is durable even if every transport commit failed.
        throw failure;
      };
      const observe = (
        message: KafkaJS.KafkaMessage,
        record: ConsumedRecord,
      ): void => {
        this.metrics?.observeConsumerRecordLag(
          BigInt(batch.highWatermark) - record.offset,
        );
        const envelope = rawEnvelope(message.value);
        if (
          envelope !== null &&
          typeof envelope === "object" &&
          typeof (envelope as { recordedAt?: unknown }).recordedAt === "string"
        )
          this.metrics?.observeConsumerEventAge(
            (envelope as { recordedAt: string }).recordedAt,
          );
      };
      let batchingDisabled = false;
      messageLoop: for (
        let messageIndex = 0;
        messageIndex < batch.messages.length;
        messageIndex++
      ) {
        const message = batch.messages[messageIndex]!;
        assertCurrentAssignment();
        await this.crashBarrier?.hit("after_kafka_poll");
        const missingKeyOrValue =
          message.key === null || message.value === null;
        const record = toConsumedRecord(topic, partition, message);
        observe(message, record);
        if (expectedOffsets.get(`${topic}/${partition}`) === undefined)
          await alignAssignment();
        const persistedOffset = await this.checkpointStore.nextOffset(
          topic,
          partition,
        );
        if (persistedOffset !== undefined)
          expectedOffsets.set(`${topic}/${partition}`, persistedOffset);
        const expected = expectedOffsets.get(`${topic}/${partition}`);
        if (expected === undefined)
          throw new Error(`partition ${topic}/${partition} was not assigned`);
        if (record.offset < expected) {
          await consumer.commitOffsets([
            { topic, partition, offset: expected.toString() },
          ]);
          resolveOffset(message.offset);
          continue;
        }
        if (record.offset > expected) {
          const attempt = `${topic}/${partition}/${expected}/${record.offset}`;
          if (!readCommittedGapAttempts.has(attempt)) {
            const offsets = await admin.fetchTopicOffsets(topic, {
              isolationLevel: KafkaJS.IsolationLevel.READ_COMMITTED,
            });
            const low = offsets.find(
              (offset) => offset.partition === partition,
            )?.low;
            if (low === undefined || BigInt(low) > expected) {
              pause();
              throw new Error(
                `projection Kafka gap is below the retained range for ${topic}/${partition}: expected ${expected}, low ${low ?? "unknown"}`,
              );
            }
            // Seek to the durable physical offset once. If the same
            // read_committed record is returned again, Kafka has proved that
            // all intervening retained log entries are invisible transaction
            // control or aborted records; a delete-only event topic cannot
            // otherwise have a visible interior gap.
            readCommittedGapAttempts.add(attempt);
            await alignPartition({ topic, partition });
            return;
          }
          readCommittedGapAttempts.delete(attempt);
        }
        if (
          replayLimits !== undefined &&
          !batchingDisabled &&
          record.offset === expected
        ) {
          const selected = selectReplayBatch(
            batch.messages,
            messageIndex,
            expected,
            replayLimits,
          );
          if (selected.length > 1) {
            const records = selected.map((item) =>
              toConsumedRecord(topic, partition, item),
            );
            for (let index = 1; index < selected.length; index++) {
              assertCurrentAssignment();
              await this.crashBarrier?.hit("after_kafka_poll");
              observe(selected[index]!, records[index]!);
            }
            const outcome = await tryReplayBatch(
              records,
              (items) =>
                withAssignment((signal) =>
                  this.transactionRunner.processBatch(items, this.apply, {
                    maxRecords: replayLimits.maxRecords,
                    requireBuildingGeneration: true,
                    transactionTimeoutMs: 10_000,
                    abortSignal: signal,
                  }),
                ),
              (nextOffset) => commitProcessed(nextOffset, selected),
            );
            if (outcome === "committed") {
              messageIndex += selected.length - 1;
              continue messageLoop;
            }
            // A non-control batch failure is not a poison record. Re-read
            // durable progress (the DB commit may have succeeded but its
            // response was lost) and isolate this fetched batch's failures
            // using the original bounded individual retry/DLQ path.
            batchingDisabled = true;
            messageIndex -= 1;
            continue messageLoop;
          }
        }
        let failure: unknown;
        for (const delay of projectionRetryDelaysMs) {
          assertCurrentAssignment();
          try {
            if (missingKeyOrValue)
              throw new Error("Kafka event record requires a key and value");
            await withAssignment((signal) =>
              this.transactionRunner.process(record, this.apply, {
                allowReadCommittedOffsetGap: record.offset > expected,
                requireBuildingGeneration: replayLimits !== undefined,
                requireActiveGeneration:
                  this.config.requireActiveGeneration === true,
                transactionTimeoutMs: 10_000,
                abortSignal: signal,
              }),
            );
          } catch (error) {
            // A revoked assignment, deliberate crash or retired replay
            // generation must stop the processing path, not poison a record.
            if (isProjectionControlError(error)) throw error;
            failure = error;
            await withHeartbeats(
              () => wait(delay, lifecycleAbort.signal),
              heartbeat,
            );
            continue;
          }
          await commitProcessed(record.offset + 1n, [message]);
          continue messageLoop;
        }
        try {
          const envelope = rawEnvelope(message.value);
          await this.failureReporter.record(
            record,
            envelope,
            failure,
            projectionRetryDelaysMs.length,
          );
          let publishError: unknown;
          for (const delay of projectionRetryDelaysMs) {
            try {
              await producer.send({
                topic: this.dlqTopic,
                messages: [
                  {
                    key: `${this.transactionRunner.projectionIdentity.name}|${this.transactionRunner.projectionIdentity.generationId}|${topic}|${partition}|${message.offset}`,
                    value: JSON.stringify({
                      projectionName:
                        this.transactionRunner.projectionIdentity.name,
                      generationId:
                        this.transactionRunner.projectionIdentity.generationId,
                      topic,
                      partition,
                      offset: message.offset,
                      error:
                        failure instanceof Error
                          ? failure.message
                          : String(failure),
                      envelope,
                    }),
                  },
                ],
              });
              await this.failureReporter.markDlqPublished(record);
              publishError = undefined;
              break;
            } catch (error) {
              publishError = error;
              await withHeartbeats(
                () => wait(delay, lifecycleAbort.signal),
                heartbeat,
              );
            }
          }
          if (publishError !== undefined) throw publishError;
        } finally {
          this.metrics?.poisonEvent();
          this.metrics?.pausePartition();
          pause();
        }
        throw failure;
      }
    };
    await consumer.run({
      eachBatchAutoResolve: false,
      eachBatch: async (payload) => {
        // Some Kafka client implementations continue dispatching callbacks
        // after an eachBatch rejection. A terminal crash or generation fence
        // must stop this adapter instance, not merely reject one callback.
        const pauseCurrent = (): void => {
          if (payload.isRunning() && !payload.isStale()) {
            try {
              payload.pause();
            } catch {
              /* the lifecycle latch still holds */
            }
          }
        };
        if (lifecycleAbort.signal.aborted) {
          pauseCurrent();
          return;
        }
        try {
          await handleBatch(payload);
        } catch (error) {
          if (
            error instanceof ProjectionCrashError ||
            error instanceof ProjectionGenerationError
          ) {
            lifecycleAbort.abort();
            pauseCurrent();
          }
          throw error;
        }
      },
    });
    try {
      const deadline = Date.now() + 30_000;
      while (consumer.assignment().length === 0) {
        if (Date.now() >= deadline)
          throw new Error(
            "Kafka consumer did not receive a partition assignment",
          );
        await wait(20);
      }
      await alignAssignment();
      resolveAssigned();
    } catch (error) {
      rejectAssigned(error);
      lifecycleAbort.abort();
      await consumer.disconnect().catch(() => undefined);
      await producer.disconnect().catch(() => undefined);
      await admin.disconnect().catch(() => undefined);
      throw error;
    }
    const disconnectConsumer = consumer.disconnect.bind(consumer);
    let disconnected = false;
    consumer.disconnect = async (): Promise<void> => {
      if (disconnected) return;
      disconnected = true;
      lifecycleAbort.abort();
      await disconnectConsumer().catch(() => undefined);
      await producer.disconnect().catch(() => undefined);
      await admin.disconnect().catch(() => undefined);
    };
    return consumer;
  }
}
