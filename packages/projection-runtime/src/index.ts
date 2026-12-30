import { createHash } from "node:crypto";
import type { Pool, PoolClient } from "pg";
import { z } from "zod";
import { UpcasterRegistry } from "@event-store/upcasting";
import {
  canonicalJson,
  partitionKey,
  StoredEventSchema,
  type StoredEvent,
} from "@event-store/contracts";

export interface ConsumedRecord {
  topic: string;
  partition: number;
  offset: bigint;
  key: string;
  headers: Readonly<Record<string, string | undefined>>;
  value: Buffer | string;
}

export interface ProjectionIdentity {
  name: string;
  generationId: string;
}

/**
 * Test-only deterministic failure points at durable projection boundaries.
 * Production callers leave this undefined; a test hook may throw to model a
 * process termination without replacing PostgreSQL or Kafka behaviour.
 */
export type ProjectionCrashPoint =
  | "after_kafka_poll"
  | "before_database_connection"
  | "after_inbox_insert"
  | "after_read_model_mutation"
  | "after_checkpoint_update"
  | "after_database_commit"
  | "before_kafka_offset_commit"
  | "after_kafka_offset_commit";

export interface ProjectionCrashBarrier {
  hit(point: ProjectionCrashPoint): Promise<void> | void;
}

const poolsWithTerminalErrorHandler = new WeakSet<Pool>();

function absorbPoolTerminalError(pool: Pool): void {
  if (poolsWithTerminalErrorHandler.has(pool)) return;
  poolsWithTerminalErrorHandler.add(pool);
  // A proxy/network split can terminate an idle socket after its client was
  // released. node-postgres emits that on Pool; without this listener Node
  // treats it as an uncaught exception before the next operation can retry.
  pool.on("error", () => undefined);
}
export type ProjectionHandler = (
  client: PoolClient,
  event: StoredEvent,
  signal: AbortSignal,
) => Promise<void>;
export type ProjectionEventTransformer = (event: StoredEvent) => StoredEvent;

/**
 * The service-owned CDC probe measures the canonical PostgreSQL→Kafka path.
 * It is a transport control record, not a domain event, so every projection
 * records its inbox/checkpoint but must never require a business schema or
 * invoke a handler for it.
 */
export function isProjectionInfrastructureEvent(event: StoredEvent): boolean {
  return (
    event.namespace === "system" &&
    event.aggregateType === "CdcLatencyProbe" &&
    event.eventName === "system.cdc.latency.probe" &&
    event.producerService === "event-store-latency-probe"
  );
}

export class ProjectionUnknownSchemaError extends Error {
  readonly code = "projection_unknown_schema";
}

/** Event payload schemas are versioned after upcasting, never inferred. */
export class ProjectionPayloadSchemas {
  readonly #schemas = new Map<string, z.ZodType<unknown>>();

  register(
    eventName: string,
    schemaVersion: number,
    schema: z.ZodType<unknown>,
  ): void {
    if (!Number.isInteger(schemaVersion) || schemaVersion < 1)
      throw new TypeError("schemaVersion must be a positive integer");
    if (
      !(schema instanceof z.ZodObject) ||
      !(schema.def.catchall instanceof z.ZodNever)
    )
      throw new TypeError(
        "projection payload schema must be a strict Zod object",
      );
    const key = `${eventName}@${schemaVersion}`;
    if (this.#schemas.has(key))
      throw new Error(`duplicate projection payload schema: ${key}`);
    this.#schemas.set(key, schema);
  }

  parse(
    eventName: string,
    schemaVersion: number,
    payload: unknown,
  ): Record<string, unknown> {
    const schema = this.#schemas.get(`${eventName}@${schemaVersion}`);
    if (schema === undefined)
      throw new ProjectionUnknownSchemaError(
        `no projection payload schema for ${eventName}@${schemaVersion}`,
      );
    const output = schema.parse(payload);
    if (output === null || typeof output !== "object" || Array.isArray(output))
      throw new TypeError(
        "projection event payload schema must yield an object",
      );
    return output as Record<string, unknown>;
  }
}

export function createProjectionEventTransformer(
  upcasters: UpcasterRegistry,
  schemas: ProjectionPayloadSchemas,
): ProjectionEventTransformer {
  return (event) => {
    const upcasted = upcasters.upcast(
      event.eventName,
      event.schemaVersion,
      event.payload,
    );
    return {
      ...event,
      schemaVersion: upcasted.version,
      payload: schemas.parse(
        event.eventName,
        upcasted.version,
        upcasted.payload,
      ),
    };
  };
}

export class ProjectionGapError extends Error {
  readonly code = "event_gap";
}
export class ProjectionIntegrityError extends Error {
  readonly code = "event_integrity";
}
export class ProjectionGenerationError extends Error {
  readonly code = "projection_generation_not_building";
}
export class ProjectionRetentionError extends Error {
  readonly code = "projection_rebuild_required";
}
export class ProjectionHandlerTimeoutError extends Error {
  readonly code = "projection_handler_timeout";
}
export class ProjectionRebalanceError extends Error {
  readonly code = "projection_rebalanced";
}
/** A test-only process termination marker that must never be retried in-process. */
export class ProjectionCrashError extends Error {}

/** Prometheus-ready operational counters for a projection worker process. */
export class ProjectionMetrics {
  private handlerSeconds = 0;
  private handlerCount = 0;
  private transactionSeconds = 0;
  private transactionCount = 0;
  private inboxDuplicates = 0;
  private gapIncidents = 0;
  private poisonEvents = 0;
  private pausedPartitions = 0;
  private checkpointAgeSeconds = 0;
  private consumerRecordLag = 0;
  private consumerEventAgeSeconds = 0;

  observeHandler(milliseconds: number): void {
    if (!Number.isFinite(milliseconds) || milliseconds < 0) return;
    this.handlerSeconds += milliseconds / 1_000;
    this.handlerCount += 1;
  }

  observeTransaction(milliseconds: number): void {
    if (!Number.isFinite(milliseconds) || milliseconds < 0) return;
    this.transactionSeconds += milliseconds / 1_000;
    this.transactionCount += 1;
  }

  inboxDuplicate(): void {
    this.inboxDuplicates += 1;
  }

  gapIncident(): void {
    this.gapIncidents += 1;
  }

  poisonEvent(): void {
    this.poisonEvents += 1;
  }

  pausePartition(): void {
    this.pausedPartitions += 1;
  }

  observeCheckpointAge(recordedAt: string): void {
    const epoch = Date.parse(recordedAt);
    if (!Number.isFinite(epoch)) return;
    this.checkpointAgeSeconds = Math.max(0, (Date.now() - epoch) / 1_000);
  }

  observeConsumerRecordLag(records: bigint): void {
    if (records < 0n) return;
    this.consumerRecordLag = Number(records);
  }

  observeConsumerEventAge(recordedAt: string): void {
    const epoch = Date.parse(recordedAt);
    if (!Number.isFinite(epoch)) return;
    this.consumerEventAgeSeconds = Math.max(0, (Date.now() - epoch) / 1_000);
  }

  prometheus(): string {
    return (
      `event_store_projection_handler_duration_seconds_sum ${this.handlerSeconds}\n` +
      `event_store_projection_handler_duration_seconds_count ${this.handlerCount}\n` +
      `event_store_projection_db_transaction_duration_seconds_sum ${this.transactionSeconds}\n` +
      `event_store_projection_db_transaction_duration_seconds_count ${this.transactionCount}\n` +
      `event_store_projection_inbox_duplicates_total ${this.inboxDuplicates}\n` +
      `event_store_projection_gap_incidents_total ${this.gapIncidents}\n` +
      `event_store_projection_poison_events_total ${this.poisonEvents}\n` +
      `event_store_projection_paused_partitions ${this.pausedPartitions}\n` +
      `event_store_projection_checkpoint_age_seconds ${this.checkpointAgeSeconds}\n` +
      `event_store_projection_consumer_record_lag ${this.consumerRecordLag}\n` +
      `event_store_projection_consumer_event_age_seconds ${this.consumerEventAgeSeconds}\n`
    );
  }
}

export const projectionRetryDelaysMs = [
  100, 250, 500, 1_000, 2_000, 5_000, 10_000, 30_000,
] as const;

export class ProjectionFailureReporter {
  constructor(
    private readonly pool: Pool,
    private readonly identity: ProjectionIdentity,
  ) {
    absorbPoolTerminalError(pool);
  }

  async record(
    record: ConsumedRecord,
    envelope: unknown,
    error: unknown,
    attemptCount: number,
  ): Promise<void> {
    const detail =
      error instanceof Error
        ? { message: error.message }
        : { message: String(error) };
    await this.pool.query(
      `INSERT INTO projection_runtime.failures(projection_name,generation_id,event_id,envelope_sha256,topic_name,partition_no,kafka_offset,attempt_count,error_code,error_detail,envelope,first_failed_at,last_failed_at)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11::jsonb,clock_timestamp(),clock_timestamp())
       ON CONFLICT (projection_name,generation_id,topic_name,partition_no,kafka_offset)
       DO UPDATE SET attempt_count=EXCLUDED.attempt_count,error_code=EXCLUDED.error_code,error_detail=EXCLUDED.error_detail,last_failed_at=EXCLUDED.last_failed_at`,
      [
        this.identity.name,
        this.identity.generationId,
        this.eventId(envelope, record),
        this.envelopeHash(record),
        record.topic,
        record.partition,
        record.offset.toString(),
        attemptCount,
        error instanceof ProjectionGapError
          ? error.code
          : "projection_handler_failed",
        JSON.stringify(detail),
        JSON.stringify(envelope),
      ],
    );
    await this.pool.query("SELECT projection_runtime.prune_failures()");
  }

  async markDlqPublished(record: ConsumedRecord): Promise<void> {
    await this.pool.query(
      `UPDATE projection_runtime.failures SET dlq_published_at=clock_timestamp(),last_failed_at=clock_timestamp()
       WHERE projection_name=$1 AND generation_id=$2 AND topic_name=$3 AND partition_no=$4 AND kafka_offset=$5`,
      [
        this.identity.name,
        this.identity.generationId,
        record.topic,
        record.partition,
        record.offset.toString(),
      ],
    );
  }

  private eventId(envelope: unknown, record: ConsumedRecord): string {
    if (envelope !== null && typeof envelope === "object") {
      const eventId = (envelope as Record<string, unknown>).eventId;
      if (typeof eventId === "string" && /^[0-9a-f-]{36}$/i.test(eventId))
        return eventId;
    }
    return this.malformedRecordId(record);
  }

  private envelopeHash(record: ConsumedRecord): string {
    const hash = record.headers.envelopeHash;
    return hash !== undefined && /^[0-9a-f]{64}$/.test(hash)
      ? hash
      : createHash("sha256").update(record.value).digest("hex");
  }

  private malformedRecordId(record: ConsumedRecord): string {
    const hex = createHash("sha256")
      .update(this.identity.name)
      .update("\0")
      .update(this.identity.generationId)
      .update("\0")
      .update(record.topic)
      .update("\0")
      .update(String(record.partition))
      .update("\0")
      .update(record.offset.toString())
      .digest("hex");
    const variant = (Number.parseInt(hex.slice(16, 18), 16) & 0x3f) | 0x80;
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-5${hex.slice(13, 16)}-${variant
      .toString(16)
      .padStart(2, "0")}${hex.slice(18, 20)}-${hex.slice(20, 32)}`;
  }
}

export class ProjectionCheckpointStore {
  constructor(
    private readonly pool: Pool,
    private readonly identity: ProjectionIdentity,
  ) {}

  get projectionIdentity(): ProjectionIdentity {
    return this.identity;
  }

  async assertBuildingGeneration(): Promise<void> {
    return this.assertGeneration("building");
  }

  async assertGeneration(status: "building" | "active"): Promise<void> {
    const result = await this.pool.query<{ status: string }>(
      "SELECT status FROM projection_runtime.generations WHERE projection_name=$1 AND generation_id=$2",
      [this.identity.name, this.identity.generationId],
    );
    if (result.rows[0]?.status !== status)
      throw new ProjectionGenerationError(
        status === "building"
          ? "replay requires a building generation"
          : "live delivery requires an active generation",
      );
  }

  async nextOffset(
    topic: string,
    partition: number,
  ): Promise<bigint | undefined> {
    const result = await this.pool.query<{ next_offset: string }>(
      "SELECT next_offset FROM projection_runtime.checkpoints WHERE projection_name=$1 AND generation_id=$2 AND topic_name=$3 AND partition_no=$4",
      [this.identity.name, this.identity.generationId, topic, partition],
    );
    return result.rows[0] === undefined
      ? undefined
      : BigInt(result.rows[0].next_offset);
  }

  /** Read the minimum across actual stores in one SQL statement when they
   * share the same Pool. Missing members remain undefined. Custom/subclassed
   * checkpoint stores retain their own nextOffset behavior. */
  static async minimumNextOffset(
    stores: readonly ProjectionCheckpointStore[],
    topic: string,
    partition: number,
  ): Promise<bigint | undefined> {
    if (stores.length < 1 || stores.length > 256)
      throw new RangeError("checkpoint members must be 1..256");
    const first = stores[0]!;
    if (
      stores.every(
        (store) =>
          Object.getPrototypeOf(store) ===
            ProjectionCheckpointStore.prototype &&
          !Object.hasOwn(store, "nextOffset") &&
          store.pool === first.pool,
      )
    ) {
      const { rows } = await first.pool.query<{
        present: number;
        minimum: string | null;
      }>(
        `SELECT count(c.next_offset)::int AS present,min(c.next_offset)::text AS minimum
         FROM unnest($1::text[],$2::uuid[]) AS members(projection_name,generation_id)
         LEFT JOIN projection_runtime.checkpoints c
           ON c.projection_name=members.projection_name AND c.generation_id=members.generation_id
          AND c.topic_name=$3 AND c.partition_no=$4`,
        [
          stores.map((store) => store.identity.name),
          stores.map((store) => store.identity.generationId),
          topic,
          partition,
        ],
      );
      const result = rows[0];
      return result?.present === stores.length && result.minimum !== null
        ? BigInt(result.minimum)
        : undefined;
    }
    const offsets = await Promise.all(
      stores.map((store) => store.nextOffset(topic, partition)),
    );
    if (offsets.some((offset) => offset === undefined)) return undefined;
    return (offsets as bigint[]).reduce((a, b) => (a < b ? a : b));
  }

  async ensureAtLowWatermark(
    topic: string,
    partition: number,
    lowWatermark: bigint,
    options: { requireReplayBeginning?: boolean } = {},
  ): Promise<bigint> {
    const existing = await this.nextOffset(topic, partition);
    if (existing !== undefined) {
      if (existing < lowWatermark)
        throw new ProjectionRetentionError(
          `checkpoint ${existing} is below Kafka low watermark ${lowWatermark}`,
        );
      return existing;
    }
    if (options.requireReplayBeginning && lowWatermark !== 0n)
      throw new ProjectionRetentionError(
        `cannot initialize replay checkpoint: beginning of topic is no longer retained (low watermark ${lowWatermark})`,
      );
    await this.pool.query(
      `INSERT INTO projection_runtime.checkpoints(projection_name,generation_id,topic_name,partition_no,next_offset,updated_at)
       VALUES ($1,$2,$3,$4,$5,clock_timestamp()) ON CONFLICT DO NOTHING`,
      [
        this.identity.name,
        this.identity.generationId,
        topic,
        partition,
        lowWatermark.toString(),
      ],
    );
    return (await this.nextOffset(topic, partition)) ?? lowWatermark;
  }
}

export interface ProjectionProcessOptions {
  allowReadCommittedOffsetGap?: boolean;
  /** Replay writers must not mutate an active or retired generation. */
  requireBuildingGeneration?: boolean;
  requireActiveGeneration?: boolean;
  transactionTimeoutMs?: number;
  abortSignal?: AbortSignal;
}

export interface ProjectionBatchOptions {
  /** Replay writers must not mutate an active or retired generation. */
  requireBuildingGeneration?: boolean;
  /** Default 128; cannot exceed 1,000 records per transaction. */
  maxRecords?: number;
  transactionTimeoutMs?: number;
  abortSignal?: AbortSignal;
}

export type ProjectionRecordResult = "processed" | "duplicate";

export interface ProjectionBatchResult {
  readonly records: readonly ProjectionRecordResult[];
  /** The durable next offset after the transaction committed. */
  readonly nextOffset: bigint;
}

/** Commits model mutation, inbox marker and checkpoint in one database transaction. */
export class ProjectionTransactionRunner {
  constructor(
    private readonly pool: Pool,
    private readonly identity: ProjectionIdentity,
    private readonly transform: ProjectionEventTransformer,
    private readonly crashBarrier?: ProjectionCrashBarrier,
    private readonly metrics?: ProjectionMetrics,
  ) {}

  get projectionIdentity(): ProjectionIdentity {
    return this.identity;
  }

  async process(
    record: ConsumedRecord,
    apply: ProjectionHandler,
    options: ProjectionProcessOptions = {},
  ): Promise<ProjectionRecordResult> {
    const result = await this.processRecords([record], apply, options, false);
    return result.records[0]!;
  }

  /**
   * Replay a bounded consecutive range from ONE topic partition in ONE DB
   * transaction. Initialize the building generation's checkpoint from the
   * authoritative retained start position before calling this method.
   * Callers commit a transport offset only after this method resolves.
   */
  async processBatch(
    records: readonly ConsumedRecord[],
    apply: ProjectionHandler,
    options: ProjectionBatchOptions = {},
  ): Promise<ProjectionBatchResult> {
    const maxRecords = options.maxRecords ?? 128;
    if (
      !Number.isSafeInteger(maxRecords) ||
      maxRecords < 1 ||
      maxRecords > 1_000
    )
      throw new TypeError("maxRecords must be an integer between 1 and 1000");
    if (records.length < 1 || records.length > maxRecords)
      throw new RangeError(
        "projection batch must contain 1 to maxRecords records",
      );
    const first = records[0]!;
    for (const [index, record] of records.entries()) {
      if (record.topic !== first.topic || record.partition !== first.partition)
        throw new ProjectionGapError(
          "projection batch must use one topic partition",
        );
      if (record.offset < 0n || record.offset !== first.offset + BigInt(index))
        throw new ProjectionGapError(
          "projection batch offsets must be consecutive",
        );
    }
    return this.processRecords(
      records,
      apply,
      {
        ...(options.requireBuildingGeneration === undefined
          ? {}
          : { requireBuildingGeneration: options.requireBuildingGeneration }),
        ...(options.transactionTimeoutMs === undefined
          ? {}
          : { transactionTimeoutMs: options.transactionTimeoutMs }),
        ...(options.abortSignal === undefined
          ? {}
          : { abortSignal: options.abortSignal }),
      },
      true,
    );
  }

  private decode(record: ConsumedRecord): {
    event: StoredEvent;
    infrastructureEvent: boolean;
    hash: string;
  } {
    const wireValue = record.value.toString();
    const envelope = JSON.parse(wireValue);
    const storedEvent = StoredEventSchema.parse(envelope);
    const infrastructureEvent = isProjectionInfrastructureEvent(storedEvent);
    const event = infrastructureEvent
      ? storedEvent
      : this.transform(storedEvent);
    const hash = record.headers.envelopeHash;
    if (hash === undefined || !/^[0-9a-f]{64}$/.test(hash))
      throw new ProjectionIntegrityError("missing or invalid envelopeHash");
    if (
      hash !==
      createHash("sha256").update(canonicalJson(envelope)).digest("hex")
    )
      throw new ProjectionIntegrityError("envelopeHash does not match value");
    if (
      record.headers.id !== event.eventId ||
      record.headers.type !== event.eventName ||
      record.headers.namespace !== event.namespace ||
      record.headers.aggregateType !== event.aggregateType ||
      record.headers.streamRevision !== event.streamRevision
    )
      throw new ProjectionIntegrityError(
        "canonical headers do not match envelope",
      );
    if (record.key !== partitionKey(event))
      throw new ProjectionIntegrityError("Kafka key does not match envelope");
    return { event, infrastructureEvent, hash };
  }

  private async processRecords(
    records: readonly ConsumedRecord[],
    apply: ProjectionHandler,
    options: ProjectionProcessOptions,
    requireCheckpoint: boolean,
  ): Promise<ProjectionBatchResult> {
    const transactionStarted = performance.now();
    if (
      options.transactionTimeoutMs !== undefined &&
      (!Number.isInteger(options.transactionTimeoutMs) ||
        options.transactionTimeoutMs <= 0)
    )
      throw new TypeError("transactionTimeoutMs must be a positive integer");
    const first = records[0]!;
    const decoded = records.map((record) => ({
      record,
      ...this.decode(record),
    }));
    await this.crashBarrier?.hit("before_database_connection");
    const client = await this.pool.connect();
    // PostgreSQL emits a terminal socket error after transaction_timeout has
    // already rejected the in-flight query. Keep a listener until disposal so
    // node-postgres does not turn that expected backend shutdown into an
    // uncaught process exception.
    const absorbTerminalClientError = (): void => undefined;
    client.on("error", absorbTerminalClientError);
    let clientClosed = false;
    let resolveClientClosed!: () => void;
    const closed = new Promise<void>((resolve) => {
      resolveClientClosed = resolve;
    });
    const markClientClosed = (): void => {
      clientClosed = true;
      resolveClientClosed();
    };
    client.once("end", markClientClosed);
    let discardClient = false;
    const abort = new AbortController();
    let timeout: ReturnType<typeof setTimeout> | undefined;
    let rejectExternalAbort!: (error: ProjectionRebalanceError) => void;
    const externalAbort = new Promise<never>((_, reject) => {
      rejectExternalAbort = reject;
    });
    void externalAbort.catch(() => undefined);
    const onExternalAbort = (): void => {
      rejectExternalAbort(
        new ProjectionRebalanceError("projection assignment was revoked"),
      );
      abort.abort();
    };
    const assertNotRebalanced = (): void => {
      if (options.abortSignal?.aborted)
        throw new ProjectionRebalanceError("projection assignment was revoked");
    };
    if (options.abortSignal?.aborted) onExternalAbort();
    else
      options.abortSignal?.addEventListener("abort", onExternalAbort, {
        once: true,
      });
    try {
      assertNotRebalanced();
      await client.query("BEGIN");
      if (options.transactionTimeoutMs !== undefined)
        await client.query(
          "SELECT set_config('transaction_timeout', $1, true)",
          [`${options.transactionTimeoutMs}ms`],
        );
      if (
        options.requireBuildingGeneration ||
        options.requireActiveGeneration
      ) {
        // SHARE locks the generation row against status changes while allowing
        // different replay partitions to commit independently.
        const generation = await client.query<{ status: string }>(
          "SELECT status FROM projection_runtime.generations WHERE projection_name=$1 AND generation_id=$2 FOR SHARE",
          [this.identity.name, this.identity.generationId],
        );
        if (
          generation.rows[0]?.status !==
          (options.requireBuildingGeneration ? "building" : "active")
        )
          throw new ProjectionGenerationError(
            options.requireBuildingGeneration
              ? "replay requires a building generation"
              : "live delivery requires an active generation",
          );
        assertNotRebalanced();
      }
      const checkpoint = await client.query<{ next_offset: string }>(
        `SELECT next_offset FROM projection_runtime.checkpoints WHERE projection_name=$1 AND generation_id=$2 AND topic_name=$3 AND partition_no=$4 FOR UPDATE`,
        [
          this.identity.name,
          this.identity.generationId,
          first.topic,
          first.partition,
        ],
      );
      assertNotRebalanced();

      if (checkpoint.rows[0] === undefined && requireCheckpoint)
        throw new ProjectionGapError(
          "projection batch requires an initialized durable checkpoint",
        );
      let nextOffset =
        checkpoint.rows[0] === undefined
          ? first.offset
          : BigInt(checkpoint.rows[0].next_offset);
      const results: ProjectionRecordResult[] = [];
      let lastEvent: StoredEvent | undefined;
      for (const { record, event, infrastructureEvent, hash } of decoded) {
        if (
          record.offset > nextOffset &&
          !options.allowReadCommittedOffsetGap
        ) {
          this.metrics?.gapIncident();
          throw new ProjectionGapError(
            `expected ${nextOffset}, got ${record.offset}`,
          );
        }
        if (record.offset < nextOffset) {
          this.metrics?.inboxDuplicate();
          results.push("duplicate");
          continue;
        }
        const inserted = await client.query(
          `INSERT INTO projection_runtime.inbox(projection_name,generation_id,event_id,envelope_sha256,topic_name,partition_no,kafka_offset,processed_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7,clock_timestamp()) ON CONFLICT DO NOTHING`,
          [
            this.identity.name,
            this.identity.generationId,
            event.eventId,
            hash,
            record.topic,
            record.partition,
            record.offset.toString(),
          ],
        );
        assertNotRebalanced();
        if (inserted.rowCount === 0) {
          this.metrics?.inboxDuplicate();
          const existing = await client.query<{ envelope_sha256: string }>(
            "SELECT envelope_sha256 FROM projection_runtime.inbox WHERE projection_name=$1 AND generation_id=$2 AND event_id=$3",
            [this.identity.name, this.identity.generationId, event.eventId],
          );
          if (existing.rows[0]?.envelope_sha256 !== hash)
            throw new ProjectionIntegrityError(
              "event id was previously observed with another hash",
            );
        } else if (!infrastructureEvent) {
          await this.crashBarrier?.hit("after_inbox_insert");
          const handlerStarted = performance.now();
          const applied = apply(client, event, abort.signal);
          const races: Promise<void>[] = [applied, externalAbort];
          if (options.transactionTimeoutMs !== undefined)
            races.push(
              new Promise<never>((_, reject) => {
                timeout = setTimeout(() => {
                  reject(
                    new ProjectionHandlerTimeoutError(
                      `projection handler exceeded ${options.transactionTimeoutMs}ms`,
                    ),
                  );
                  abort.abort();
                }, options.transactionTimeoutMs);
              }),
            );
          try {
            await Promise.race(races);
            this.metrics?.observeHandler(performance.now() - handlerStarted);
          } finally {
            if (timeout !== undefined) clearTimeout(timeout);
            timeout = undefined;
          }
          assertNotRebalanced();
          await this.crashBarrier?.hit("after_read_model_mutation");
        }
        assertNotRebalanced();
        nextOffset = record.offset + 1n;
        lastEvent = event;
        results.push(inserted.rowCount === 1 ? "processed" : "duplicate");
      }
      if (lastEvent !== undefined) {
        await client.query(
          `INSERT INTO projection_runtime.checkpoints(projection_name,generation_id,topic_name,partition_no,next_offset,last_event_id,updated_at)
           VALUES ($1,$2,$3,$4,$5,$6,clock_timestamp())
           ON CONFLICT (projection_name,generation_id,topic_name,partition_no)
           DO UPDATE SET next_offset=EXCLUDED.next_offset,last_event_id=EXCLUDED.last_event_id,updated_at=EXCLUDED.updated_at`,
          [
            this.identity.name,
            this.identity.generationId,
            first.topic,
            first.partition,
            nextOffset.toString(),
            lastEvent.eventId,
          ],
        );
        assertNotRebalanced();
        await this.crashBarrier?.hit("after_checkpoint_update");
      }
      assertNotRebalanced();
      await client.query("COMMIT");
      if (lastEvent !== undefined) {
        this.metrics?.observeCheckpointAge(lastEvent.recordedAt);
        await this.crashBarrier?.hit("after_database_commit");
      }
      return { records: results, nextOffset };
    } catch (error) {
      // transaction_timeout intentionally terminates the backend. Never place
      // that connection back in the pool after PostgreSQL reports 25P04.
      discardClient =
        (error as { code?: unknown }).code === "25P04" ||
        error instanceof ProjectionHandlerTimeoutError ||
        error instanceof ProjectionRebalanceError;
      await client.query("ROLLBACK").catch(() => undefined);
      throw error;
    } finally {
      this.metrics?.observeTransaction(performance.now() - transactionStarted);
      if (timeout !== undefined) clearTimeout(timeout);
      options.abortSignal?.removeEventListener("abort", onExternalAbort);
      if (discardClient) {
        // A handler can ignore AbortSignal and resume after this method has
        // returned. Destroy and await the physical connection so it cannot
        // issue a late query on a pooled session or affect a later record.
        client.release(new Error("transaction timeout"));
        if (!clientClosed) await closed;
      } else {
        client.release();
        client.off("error", absorbTerminalClientError);
        client.off("end", markClientClosed);
      }
    }
  }
}

export interface OrderedConsumer {
  records(): AsyncIterable<ConsumedRecord>;
  commit(topic: string, partition: number, nextOffset: bigint): Promise<void>;
  pause(topic: string, partition: number): Promise<void>;
}

/** The adapter commits Kafka only after `ProjectionTransactionRunner` has committed PostgreSQL. */
export class OrderedProjectionConsumer {
  constructor(
    private readonly consumer: OrderedConsumer,
    private readonly runner: ProjectionTransactionRunner,
    private readonly apply: ProjectionHandler,
  ) {}

  async run(): Promise<void> {
    for await (const record of this.consumer.records()) {
      try {
        await this.runner.process(record, this.apply);
        await this.consumer.commit(
          record.topic,
          record.partition,
          record.offset + 1n,
        );
      } catch (error) {
        await this.consumer.pause(record.topic, record.partition);
        throw error;
      }
    }
  }
}

export { KafkaProjectionRunner } from "./kafka.js";
export type { KafkaProjectionConfig } from "./kafka.js";
export type { KafkaReplayBatchOptions } from "./replay-batching.js";

export * from "./feed.js";

export * from "./row-journal.js";

export * from "./row-http.js";

export * from "./row-query.js";
export * from "./dispatch.js";
export * from "./source-backfill.js";
export * from "./shared-kafka.js";

export * from "./typed-runtime.js";
