import { fileURLToPath } from "node:url";
import { createHash } from "node:crypto";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { Pool, type PoolClient } from "pg";
import { partitionKey } from "@event-store/contracts";
import { PostgresEventStore } from "@event-store/postgres-store";

export interface GenerationIdentity {
  projectionName: string;
  generationId: string;
}

export interface ReplayIdentity extends GenerationIdentity {
  replayId: string;
}

export interface SourceManifestVerification {
  /** The complete event namespace consumed by this projection. */
  namespace: string;
  /** Verified identity of the live broker cluster, not a host or label. */
  liveClusterEpoch: string;
  checksums: () => Promise<{ expected: string; actual: string }>;
}

export interface ReplayVerification {
  /**
   * Readable-record lag measured by the projection runtime itself. This must
   * account for Kafka transaction-control records, which Admin high watermarks
   * cannot safely use as consumer lag.
   */
  kafkaLag: () => Promise<bigint>;
  /** The replay projection consumer group that committed every barrier. */
  consumerGroupId: string;
  /** Optional verified live Kafka cluster identity for epoch-aware consumers. */
  liveClusterEpoch?: string;
  /** Projection-specific deterministic full-fold and rebuilt-model checksums. */
  checksums: () => Promise<{ expected: string; actual: string }>;
}

/**
 * Implemented by the replay projection runtime, not by the operator shell.
 * It supplies the runtime's readable lag and independently-derived model
 * checksums to the activation command.
 */
export interface ReplayVerificationModule {
  createReplayVerification: (
    identity: ReplayIdentity,
  ) => Promise<ReplayVerification> | ReplayVerification;
}

export interface ReplayBarrier {
  partition: number;
  aggregateId: string;
  eventId: string;
}

/** A replay barrier as received by the projection's Kafka consumer. */
export interface ConsumedReplayRecord {
  topic: string;
  partition: number;
  offset: string | bigint;
  value: Buffer | string;
}

export interface ReplayStartOptions {
  identity: ReplayIdentity;
  coordinatorDatabaseUrl: string;
  appendDatabaseUrl: string;
  connectorUrl: string;
  brokers: string[];
  replicationFactor?: number;
  connectorDatabase: Parameters<typeof replayConnectorConfig>[1];
}

export interface RecoveryStartOptions {
  identity: ReplayIdentity;
  coordinatorDatabaseUrl: string;
  appendDatabaseUrl: string;
  connectorUrl: string;
  connectorDatabase: Parameters<typeof recoveryConnectorConfig>[1];
}

/** Runtime-owned evidence required before a recovered CDC slot can take writes. */
export interface RecoveryCutoverVerification {
  projectionName: string;
  generationId: string;
  replayId: string;
  consumerGroupId: string;
  /** Must measure readable records, not raw Kafka high-watermark positions. */
  kafkaLag: () => Promise<bigint>;
}

const kafkaPartitionCount = 24;
const maxReplayIdLength = 44;

function assertReplayId(replayId: string): void {
  if (!new RegExp(`^[a-z0-9-]{1,${maxReplayIdLength}}$`).test(replayId))
    throw new Error(
      `replayId must be lowercase alphanumeric/hyphen and at most ${maxReplayIdLength} characters`,
    );
}

function assertRecoveryId(recoveryId: string): void {
  assertReplayId(recoveryId);
  // `event_store_recovery_` plus the suffix must also satisfy the SQL
  // ownership gate's 50-character suffix and PostgreSQL's 63-byte limit.
  if (recoveryId.length > 41)
    throw new Error("recoveryId must be at most 41 characters");
}

/** PostgreSQL replication-slot names have a 63-byte limit. */
export function replaySlotName(replayId: string): string {
  assertReplayId(replayId);
  return `event_store_replay_${replayId.replaceAll("-", "_")}`;
}

export function replayTopicName(replayId: string): string {
  assertReplayId(replayId);
  return `event-store.replay.${replayId}.v1`;
}

/** Stable group identity shared by the coordinator and the actual replay worker. */
export function replayConsumerGroupId(identity: ReplayIdentity): string {
  return `projection-replay-${createHash("sha256")
    .update(
      JSON.stringify([
        identity.projectionName,
        identity.generationId,
        identity.replayId,
      ]),
    )
    .digest("hex")}`;
}

/** PostgreSQL replication-slot names have a 63-byte limit. */
export function recoverySlotName(recoveryId: string): string {
  assertRecoveryId(recoveryId);
  return `event_store_recovery_${recoveryId.replaceAll("-", "_")}`;
}

export function recoveryConnectorName(recoveryId: string): string {
  assertRecoveryId(recoveryId);
  return `event-store-recovery-${recoveryId}`;
}

/** Creates and verifies the fixed partition topology required by replay barriers. */
export async function ensureReplayTopic(
  brokers: string[],
  replayId: string,
  replicationFactor = 3,
): Promise<void> {
  if (brokers.length === 0)
    throw new Error("at least one Kafka broker is required");
  const topic = replayTopicName(replayId);
  const kafka = new KafkaJS.Kafka({ kafkaJS: { brokers } });
  const admin = kafka.admin();
  await admin.connect();
  try {
    await admin.createTopics({
      topics: [
        {
          topic,
          numPartitions: kafkaPartitionCount,
          replicationFactor,
          configEntries: [
            { name: "cleanup.policy", value: "delete" },
            {
              name: "min.insync.replicas",
              value: String(Math.min(2, replicationFactor)),
            },
          ],
        },
      ],
    });
    const metadataDeadline = Date.now() + 10_000;
    let metadata: Awaited<ReturnType<typeof admin.fetchTopicMetadata>> = [];
    while (true) {
      try {
        metadata = await admin.fetchTopicMetadata({ topics: [topic] });
        break;
      } catch (error) {
        if (Date.now() >= metadataDeadline) throw error;
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    }
    const partitions = metadata[0]?.partitions;
    if (partitions?.length !== kafkaPartitionCount)
      throw new Error(
        `replay topic ${topic} must have ${kafkaPartitionCount} partitions`,
      );
    const minInSyncReplicas = Math.min(2, replicationFactor);
    for (const partition of partitions) {
      if (partition.replicas.length !== replicationFactor)
        throw new Error(
          `replay topic ${topic}/${partition.partitionId} has RF=${partition.replicas.length}; expected ${replicationFactor}`,
        );
      if (partition.isr.length < minInSyncReplicas)
        throw new Error(
          `replay topic ${topic}/${partition.partitionId} has ISR=${partition.isr.length}; requires ${minInSyncReplicas}`,
        );
    }
  } finally {
    await admin.disconnect();
  }
}

function murmur2(bytes: Uint8Array): number {
  let hash = 0x9747b28c ^ bytes.length;
  let index = 0;
  while (bytes.length - index >= 4) {
    let word =
      bytes[index]! |
      (bytes[index + 1]! << 8) |
      (bytes[index + 2]! << 16) |
      (bytes[index + 3]! << 24);
    word = Math.imul(word, 0x5bd1e995);
    word ^= word >>> 24;
    word = Math.imul(word, 0x5bd1e995);
    hash = Math.imul(hash, 0x5bd1e995) ^ word;
    index += 4;
  }
  switch (bytes.length - index) {
    case 3:
      hash ^= bytes[index + 2]! << 16;
    // fall through
    case 2:
      hash ^= bytes[index + 1]! << 8;
    // fall through
    case 1:
      hash ^= bytes[index]!;
      hash = Math.imul(hash, 0x5bd1e995);
  }
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0x5bd1e995);
  return (hash ^ (hash >>> 15)) >>> 0;
}

export function kafkaDefaultPartition(key: string): number {
  return (murmur2(Buffer.from(key)) & 0x7fffffff) % kafkaPartitionCount;
}

function barrierAggregateId(replayId: string, partition: number): string {
  for (let attempts = 0; attempts < 10_000; attempts += 1) {
    const aggregateId = stableBarrierId(
      replayId,
      partition,
      `aggregate-${attempts}`,
    );
    if (
      kafkaDefaultPartition(
        partitionKey({
          namespace: "system",
          aggregateType: "Barrier",
          aggregateId,
        }),
      ) === partition
    )
      return aggregateId;
  }
  throw new Error(
    `unable to find a Kafka key for replay partition ${partition}`,
  );
}

function stableBarrierId(
  replayId: string,
  partition: number,
  kind: string,
): string {
  const bytes = createHash("sha256")
    .update(`${kind}:${replayId}:${partition}`)
    .digest()
    .subarray(0, 16);
  bytes[6] = (bytes[6]! & 0x0f) | 0x70;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = bytes.toString("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

/** Appends exactly one partition-verified barrier event for each replay partition. */
export async function appendReplayBarriers(
  store: PostgresEventStore,
  replayId: string,
): Promise<ReplayBarrier[]> {
  assertReplayId(replayId);
  const barriers: ReplayBarrier[] = [];
  for (let partition = 0; partition < kafkaPartitionCount; partition += 1) {
    const aggregateId = barrierAggregateId(replayId, partition);
    const requestId = stableBarrierId(replayId, partition, "request");
    const result = await store.appendRecoveryBarrier(
      replayId,
      partition,
      aggregateId,
      requestId,
    );
    const eventId = result.events[0]?.eventId;
    if (eventId === undefined)
      throw new Error("replay barrier append returned no event");
    barriers.push({ partition, aggregateId, eventId });
  }
  return barriers;
}

/** Coordinates the durable DB half of a temporary connector rebuild. */
export class ReplayCoordinator {
  constructor(
    private readonly pool: Pool,
    private readonly connectorUrl: string,
    private readonly brokers: string[],
    private readonly replayReplicationFactor = 3,
  ) {}

  async createGeneration(identity: GenerationIdentity): Promise<void> {
    await this.pool.query(
      `INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at)
       VALUES ($1,$2,'building',clock_timestamp())
       ON CONFLICT (projection_name,generation_id) DO NOTHING`,
      [identity.projectionName, identity.generationId],
    );
  }

  async deployConnector(
    identity: ReplayIdentity,
    config: Record<string, string>,
  ): Promise<void> {
    await ensureReplayTopic(
      this.brokers,
      identity.replayId,
      this.replayReplicationFactor,
    );
    const response = await fetch(
      `${this.connectorUrl}/connectors/event-store-replay-${identity.replayId}/config`,
      {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(config),
      },
    );
    if (!response.ok)
      throw new Error(
        `replay connector deployment failed: ${await response.text()}`,
      );
    const slotName = replaySlotName(identity.replayId);
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      const [status, slot] = await Promise.all([
        fetch(
          `${this.connectorUrl}/connectors/event-store-replay-${identity.replayId}/status`,
        ).then((result) =>
          result.ok
            ? (result.json() as Promise<{
                connector?: { state?: string };
                tasks?: { state?: string }[];
              }>)
            : undefined,
        ),
        this.pool.query<{ active: boolean }>(
          "SELECT active FROM pg_replication_slots WHERE slot_name=$1",
          [slotName],
        ),
      ]);
      if (
        status?.connector?.state === "RUNNING" &&
        status.tasks?.length === 1 &&
        status.tasks[0]?.state === "RUNNING" &&
        slot.rows[0]?.active === true
      )
        return;
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
    throw new Error(
      `replay connector ${identity.replayId} did not become ready`,
    );
  }

  /** Optional observer API. Evidence is accepted only after the actual model
   * transaction has committed its inbox and checkpoint; activation independently
   * reconstructs evidence, so a crash before this call cannot lose proof. */
  async recordBarrier(
    identity: ReplayIdentity,
    record: ConsumedReplayRecord,
  ): Promise<void> {
    const client = await this.pool.connect();
    try {
      const proof = await this.durableBarriers(client, identity);
      const hash = createHash("sha256").update(record.value).digest("hex");
      if (
        !proof.some(
          (row) =>
            row.partition_no === record.partition &&
            row.topic_name === record.topic &&
            BigInt(row.kafka_offset) === BigInt(record.offset) &&
            row.envelope_sha256 === hash,
        )
      )
        throw new Error("replay barrier lacks a committed model transaction");
    } finally {
      client.release();
    }
  }

  private async durableBarriers(client: PoolClient, identity: ReplayIdentity) {
    const { rows } = await client.query<{
      topic_name: string;
      partition_no: number;
      kafka_offset: string;
      event_id: string;
      envelope_sha256: string;
      partition_key: string;
    }>(
      `SELECT i.topic_name,i.partition_no,i.kafka_offset,i.event_id,i.envelope_sha256,e.partition_key
       FROM event_store.events e
       JOIN projection_runtime.inbox i ON i.event_id=e.event_id AND i.envelope_sha256=e.envelope_sha256
       JOIN projection_runtime.checkpoints c ON c.projection_name=i.projection_name
         AND c.generation_id=i.generation_id AND c.topic_name=i.topic_name AND c.partition_no=i.partition_no
       WHERE i.projection_name=$1 AND i.generation_id=$2 AND i.topic_name=$3
         AND e.event_name='system.replaybarrier' AND e.event_envelope->'payload'->>'replayId'=$4
         AND e.event_envelope->'payload'->>'partition'=i.partition_no::text
         AND c.next_offset>i.kafka_offset ORDER BY i.partition_no`,
      [
        identity.projectionName,
        identity.generationId,
        replayTopicName(identity.replayId),
        identity.replayId,
      ],
    );
    return rows.filter(
      (row) => kafkaDefaultPartition(row.partition_key) === row.partition_no,
    );
  }

  async activate(
    identity: ReplayIdentity,
    verification: ReplayVerification,
  ): Promise<void> {
    const kafkaLag = await verification.kafkaLag();
    if (kafkaLag !== 0n) throw new Error(`replay Kafka lag is ${kafkaLag}`);
    await this.withGenerationFence(identity, async (client) => {
      const barriers = await this.durableBarriers(client, identity);
      if (
        barriers.length !== kafkaPartitionCount ||
        new Set(barriers.map((row) => row.partition_no)).size !==
          kafkaPartitionCount
      )
        throw new Error(
          "all 24 replay barriers must be processed in committed model transactions",
        );
      if (verification.consumerGroupId !== replayConsumerGroupId(identity))
        throw new Error("unexpected replay consumer group");
      await this.assertBarrierOffsetsCommitted(
        identity,
        verification.consumerGroupId,
        barriers,
      );
      const reconciliation = await client.query<{
        missing: boolean;
        unknown: boolean;
      }>(
        `SELECT
        EXISTS (SELECT 1 FROM event_store.events e WHERE NOT EXISTS (SELECT 1 FROM projection_runtime.inbox i WHERE i.projection_name=$1 AND i.generation_id=$2 AND i.topic_name=$3 AND i.event_id=e.event_id AND i.envelope_sha256=e.envelope_sha256)) AS missing,
        EXISTS (SELECT 1 FROM projection_runtime.inbox i WHERE i.projection_name=$1 AND i.generation_id=$2 AND (i.topic_name<>$3 OR NOT EXISTS (SELECT 1 FROM event_store.events e WHERE e.event_id=i.event_id AND e.envelope_sha256=i.envelope_sha256))) AS unknown`,
        [
          identity.projectionName,
          identity.generationId,
          replayTopicName(identity.replayId),
        ],
      );
      if (
        reconciliation.rows[0]?.missing !== false ||
        reconciliation.rows[0]?.unknown !== false
      )
        throw new Error(
          "replay event-id and hash reconciliation is incomplete",
        );
      await this.assertVerifiedModel(client, identity, verification.checksums);
      await this.seedLiveCheckpoints(
        client,
        identity,
        verification.liveClusterEpoch,
      );
      // Materialize only independently verified durable evidence. Old observer
      // rows are replaced, including those left by earlier implementations.
      await client.query(
        "DELETE FROM projection_runtime.replay_barriers WHERE projection_name=$1 AND generation_id=$2",
        [identity.projectionName, identity.generationId],
      );
      for (const row of barriers)
        await client.query(
          `INSERT INTO projection_runtime.replay_barriers(projection_name,generation_id,partition_no,event_id,topic_name,kafka_offset,processed_at) VALUES ($1,$2,$3,$4,$5,$6,clock_timestamp())`,
          [
            identity.projectionName,
            identity.generationId,
            row.partition_no,
            row.event_id,
            row.topic_name,
            row.kafka_offset,
          ],
        );
      await this.switchGeneration(client, identity);
    });
  }

  /** Activate a completely captured namespace while the source is fenced.
   * A late post-capture event is a refusal, not an online catch-up claim. */
  async activateSourceManifest(
    identity: GenerationIdentity,
    verification: SourceManifestVerification,
  ): Promise<void> {
    if (
      !/^[a-z][a-z0-9-]{1,62}$/.test(verification.namespace) ||
      typeof verification.liveClusterEpoch !== "string" ||
      verification.liveClusterEpoch.length < 1 ||
      verification.liveClusterEpoch.length > 256
    )
      throw new Error(
        "invalid source namespace or verified live cluster epoch",
      );
    await this.withGenerationFence(identity, async (client) => {
      const manifest = await client.query<{
        namespace: string;
        event_count: string;
        ready: boolean;
      }>(
        `SELECT namespace,event_count::text,(ready_at IS NOT NULL) AS ready
         FROM projection_runtime.source_manifests WHERE projection_name=$1 AND generation_id=$2 FOR UPDATE`,
        [identity.projectionName, identity.generationId],
      );
      const captured = manifest.rows[0];
      if (
        captured?.namespace !== verification.namespace ||
        captured.ready !== true
      )
        throw new Error("namespace manifest not ready");
      const topic = `source-manifest:${verification.namespace}`;
      const checkpoint = await client.query<{ next_offset: string }>(
        "SELECT next_offset::text FROM projection_runtime.checkpoints WHERE projection_name=$1 AND generation_id=$2 AND topic_name=$3 AND partition_no=0 FOR UPDATE",
        [identity.projectionName, identity.generationId, topic],
      );
      if (checkpoint.rows[0]?.next_offset !== captured.event_count)
        throw new Error("namespace manifest checkpoint incomplete");
      // The proof fixes both the current canonical source set and each
      // manifest ordinal. A forged ready marker or inbox position cannot pass.
      const proof = await client.query<{
        missing: boolean;
        unknown: boolean;
        manifest_mismatch: boolean;
        manifest_count: string;
      }>(
        `SELECT
         EXISTS (SELECT 1 FROM event_store.events e WHERE e.namespace=$3 AND NOT EXISTS (
           SELECT 1 FROM projection_runtime.inbox i WHERE i.projection_name=$1 AND i.generation_id=$2 AND i.topic_name=$4 AND i.partition_no=0 AND i.event_id=e.event_id AND i.envelope_sha256=e.envelope_sha256)) AS missing,
         EXISTS (SELECT 1 FROM projection_runtime.inbox i WHERE i.projection_name=$1 AND i.generation_id=$2 AND
           (i.topic_name<>$4 OR i.partition_no<>0 OR NOT EXISTS (SELECT 1 FROM event_store.events e WHERE e.namespace=$3 AND e.event_id=i.event_id AND e.envelope_sha256=i.envelope_sha256) OR NOT EXISTS (SELECT 1 FROM projection_runtime.source_manifest_events m WHERE m.projection_name=$1 AND m.generation_id=$2 AND m.ordinal=i.kafka_offset AND (m.event_envelope->>'eventId')=i.event_id::text AND m.envelope_sha256=i.envelope_sha256))) AS unknown,
         EXISTS (SELECT 1 FROM projection_runtime.source_manifest_events m WHERE m.projection_name=$1 AND m.generation_id=$2 AND (m.ordinal >= $5::bigint OR NOT EXISTS (
           SELECT 1 FROM projection_runtime.inbox i WHERE i.projection_name=$1 AND i.generation_id=$2 AND i.topic_name=$4 AND i.partition_no=0 AND i.kafka_offset=m.ordinal AND i.event_id::text=(m.event_envelope->>'eventId') AND i.envelope_sha256=m.envelope_sha256))) AS manifest_mismatch,
         (SELECT count(*)::text FROM projection_runtime.source_manifest_events m WHERE m.projection_name=$1 AND m.generation_id=$2) AS manifest_count`,
        [
          identity.projectionName,
          identity.generationId,
          verification.namespace,
          topic,
          captured.event_count,
        ],
      );
      const row = proof.rows[0];
      if (
        row?.missing !== false ||
        row.unknown !== false ||
        row.manifest_mismatch !== false ||
        row.manifest_count !== captured.event_count
      )
        throw new Error(
          "source namespace event-id, hash and manifest reconciliation incomplete",
        );
      await this.assertVerifiedModel(client, identity, verification.checksums);
      await this.seedLiveCheckpoints(
        client,
        identity,
        verification.liveClusterEpoch,
      );
      await this.switchGeneration(client, identity);
    });
  }

  private async withGenerationFence(
    identity: GenerationIdentity,
    verify: (client: PoolClient) => Promise<void>,
  ): Promise<void> {
    const client = await this.pool.connect();
    let discard = false;
    const absorbError = () => undefined;
    client.on("error", absorbError);
    try {
      await client.query("BEGIN");
      await client.query(
        "SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s'; SET LOCAL idle_in_transaction_session_timeout='30s'",
      );
      // Source inserts and generation-fenced mutations remain blocked during
      // canonical reconciliation and offset seeding. This is a write pause.
      await client.query("LOCK TABLE event_store.events IN SHARE MODE");
      const generation = await client.query<{ status: string }>(
        "SELECT status FROM projection_runtime.generations WHERE projection_name=$1 AND generation_id=$2 FOR UPDATE",
        [identity.projectionName, identity.generationId],
      );
      if (generation.rows[0]?.status !== "building")
        throw new Error("replay generation is not in building state");
      await verify(client);
      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK").catch(() => {
        discard = true;
      });
      throw error;
    } finally {
      if (discard)
        client.release(new Error("generation fence transaction interrupted"));
      else {
        client.off("error", absorbError);
        client.release();
      }
    }
  }

  private async assertVerifiedModel(
    client: PoolClient,
    identity: GenerationIdentity,
    verifyChecksums: () => Promise<{ expected: string; actual: string }>,
  ): Promise<void> {
    const failures = await client.query<{ count: number }>(
      "SELECT count(*)::int AS count FROM projection_runtime.failures WHERE projection_name=$1 AND generation_id=$2",
      [identity.projectionName, identity.generationId],
    );
    if (failures.rows[0]?.count !== 0)
      throw new Error("generation has failures");
    const checksums = await verifyChecksums();
    if (checksums.expected !== checksums.actual)
      throw new Error("replay checksum differs from full fold");
  }

  private async seedLiveCheckpoints(
    client: PoolClient,
    identity: GenerationIdentity,
    clusterEpoch?: string,
  ): Promise<void> {
    // Start live delivery at the retained low watermarks. Previously folded
    // events deduplicate by event ID; events appended after this fence cannot
    // precede the captured offsets. Retention loss later fails closed.
    const kafka = new KafkaJS.Kafka({ kafkaJS: { brokers: this.brokers } });
    const admin = kafka.admin();
    await admin.connect();
    try {
      const topic = "event-store.events.v1";
      if (clusterEpoch !== undefined) {
        if (clusterEpoch.length < 1 || clusterEpoch.length > 256)
          throw new Error("invalid live Kafka cluster epoch");
        await client.query(
          `INSERT INTO projection_runtime.transport_epochs(projection_name,generation_id,topic_name,cluster_epoch) VALUES ($1,$2,$3,$4)`,
          [identity.projectionName, identity.generationId, topic, clusterEpoch],
        );
      }
      const offsets = await admin.fetchTopicOffsets(topic, {
        isolationLevel: KafkaJS.IsolationLevel.READ_COMMITTED,
      });
      if (
        offsets.length !== kafkaPartitionCount ||
        new Set(offsets.map((row) => row.partition)).size !==
          kafkaPartitionCount ||
        offsets.some(
          (row) =>
            !Number.isInteger(row.partition) ||
            row.partition < 0 ||
            row.partition >= kafkaPartitionCount,
        )
      )
        throw new Error(
          "live topic partition topology does not match event-store topology",
        );
      for (const row of offsets) {
        if (row.low === undefined || BigInt(row.low) < 0n)
          throw new Error("live topic low watermark unavailable");
        await client.query(
          `INSERT INTO projection_runtime.checkpoints(projection_name,generation_id,topic_name,partition_no,next_offset,updated_at) VALUES ($1,$2,$3,$4,$5,clock_timestamp())`,
          [
            identity.projectionName,
            identity.generationId,
            topic,
            row.partition,
            row.low,
          ],
        );
      }
    } finally {
      await admin.disconnect();
    }
  }

  private async switchGeneration(
    client: PoolClient,
    identity: GenerationIdentity,
  ): Promise<void> {
    await client.query(
      "UPDATE projection_runtime.generations SET status='retired' WHERE projection_name=$1 AND status='active'",
      [identity.projectionName],
    );
    const activated = await client.query(
      "UPDATE projection_runtime.generations SET status='active',activated_at=clock_timestamp() WHERE projection_name=$1 AND generation_id=$2 AND status='building'",
      [identity.projectionName, identity.generationId],
    );
    if (activated.rowCount !== 1)
      throw new Error("replay generation is not in building state");
  }

  private async assertBarrierOffsetsCommitted(
    identity: ReplayIdentity,
    consumerGroupId: string,
    barriers: {
      topic_name: string | null;
      partition_no: number;
      kafka_offset: string | null;
    }[],
  ): Promise<void> {
    const topic = replayTopicName(identity.replayId);
    if (
      barriers.length !== kafkaPartitionCount ||
      barriers.some(
        (barrier) =>
          barrier.topic_name !== topic || barrier.kafka_offset === null,
      )
    )
      throw new Error("replay barriers lack Kafka delivery proof");
    const kafka = new KafkaJS.Kafka({ kafkaJS: { brokers: this.brokers } });
    const admin = kafka.admin();
    await admin.connect();
    try {
      const offsets = await admin.fetchOffsets({
        groupId: consumerGroupId,
        topics: [topic],
      });
      const committed = new Map(
        (offsets[0]?.partitions ?? []).map((partition) => [
          partition.partition,
          BigInt(partition.offset),
        ]),
      );
      for (const barrier of barriers) {
        const offset = BigInt(barrier.kafka_offset!);
        const position = committed.get(barrier.partition_no);
        if (position === undefined || position <= offset)
          throw new Error(
            `replay barrier ${barrier.partition_no} was not consumed and committed`,
          );
      }
    } finally {
      await admin.disconnect();
    }
  }

  async teardown(identity: ReplayIdentity): Promise<void> {
    const slotName = replaySlotName(identity.replayId);
    const response = await fetch(
      `${this.connectorUrl}/connectors/event-store-replay-${identity.replayId}`,
      { method: "DELETE" },
    );
    if (!response.ok && response.status !== 404)
      throw new Error(
        `replay connector deletion failed: ${await response.text()}`,
      );
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      const slot = await this.pool.query<{ active: boolean }>(
        "SELECT active FROM pg_replication_slots WHERE slot_name=$1",
        [slotName],
      );
      if (slot.rows[0]?.active !== true) {
        if (slot.rows[0] !== undefined)
          await this.pool.query("SELECT pg_drop_replication_slot($1)", [
            slotName,
          ]);
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
    throw new Error(`replay connector did not release slot ${slotName}`);
  }
}

/**
 * Performs the external half of slot-loss cutover before invoking the
 * database's durable barrier/reconciliation gate. This keeps arbitrary SQL
 * arguments from being treated as proof that Connect and Kafka are healthy.
 */
export class RecoveryCutoverCoordinator {
  constructor(
    private readonly pool: Pool,
    private readonly connectorUrl: string,
    private readonly brokers: string[],
  ) {}

  async activate(
    slotName: string,
    connectorName: string,
    walBudgetBytes: bigint,
    verification: RecoveryCutoverVerification,
  ): Promise<void> {
    if ((await verification.kafkaLag()) !== 0n)
      throw new Error("recovery projection Kafka lag is not zero");
    const current = await this.pool.query<{
      cdc_slot_name: string;
      cdc_connector_name: string;
    }>(
      "SELECT cdc_slot_name,cdc_connector_name FROM event_store.runtime_config WHERE singleton",
    );
    const oldSlotName = current.rows[0]?.cdc_slot_name;
    const oldConnectorName = current.rows[0]?.cdc_connector_name;
    if (oldSlotName === undefined || oldConnectorName === undefined)
      throw new Error("current CDC ownership is unavailable");
    const timeline = await this.pool.query<{ timeline_id: number }>(
      "SELECT event_store.current_timeline_id() AS timeline_id",
    );
    const expectedTimelineId = timeline.rows[0]?.timeline_id;
    if (expectedTimelineId === undefined)
      throw new Error("current PostgreSQL timeline is unavailable");
    // Validate the database-owned failover invariant before retiring the old
    // cursor. The activation function repeats this check inside its cutover
    // transaction to cover races after this external preflight.
    await this.pool.query(
      "SELECT event_store.assert_recovery_cdc_slot_ready($1)",
      [slotName],
    );
    await Promise.all([
      this.assertConnectorDelivery(slotName, connectorName),
      this.assertConsumerGroup(verification),
    ]);
    // Persist a complete event-id/barrier proof before destructive retirement.
    // The activation transaction repeats it, and SQL accepts it only on the
    // current PostgreSQL promotion timeline.
    await this.pool.query(
      "SELECT event_store.verify_recovery_cdc_cutover($1,$2,$3,$4,$5,$6,$7)",
      [
        slotName,
        connectorName,
        verification.projectionName,
        verification.generationId,
        verification.replayId,
        verification.consumerGroupId,
        expectedTimelineId,
      ],
    );
    await this.retirePreviousDelivery(
      oldSlotName,
      oldConnectorName,
      slotName,
      connectorName,
    );
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      await client.query(
        "SELECT event_store.verify_recovery_cdc_cutover($1,$2,$3,$4,$5,$6,$7)",
        [
          slotName,
          connectorName,
          verification.projectionName,
          verification.generationId,
          verification.replayId,
          verification.consumerGroupId,
          expectedTimelineId,
        ],
      );
      // The same full event-id proof also closes a real delivery incident.
      // This runs in the activation transaction: its config-row lock fences
      // barrier/probe appends until admission is reopened below.
      await client.query(
        "SELECT event_store.record_cdc_timeline_reconciliation($1,$2,$3)",
        [
          verification.projectionName,
          verification.generationId,
          expectedTimelineId,
        ],
      );
      await client.query(
        "SELECT event_store.activate_recovery_cdc_slot($1,$2,$3)",
        [slotName, connectorName, walBudgetBytes.toString()],
      );
      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK").catch(() => undefined);
      throw error;
    } finally {
      client.release();
    }
  }

  private async retirePreviousDelivery(
    oldSlotName: string,
    oldConnectorName: string,
    recoverySlotName: string,
    recoveryConnectorName: string,
  ): Promise<void> {
    if (oldConnectorName !== recoveryConnectorName) {
      const response = await fetch(
        `${this.connectorUrl}/connectors/${oldConnectorName}`,
        { method: "DELETE" },
      );
      if (!response.ok && response.status !== 404)
        throw new Error(
          `could not remove old CDC connector: ${await response.text()}`,
        );
    }
    if (oldSlotName === recoverySlotName) return;
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      const slot = await this.pool.query<{ active: boolean }>(
        "SELECT active FROM pg_replication_slots WHERE slot_name=$1",
        [oldSlotName],
      );
      if (slot.rows[0] === undefined) return;
      if (slot.rows[0].active === false) {
        try {
          await this.pool.query("SELECT pg_drop_replication_slot($1)", [
            oldSlotName,
          ]);
        } catch (error) {
          if ((error as { code?: string }).code !== "42704") throw error;
        }
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    throw new Error("old CDC slot did not stop after connector removal");
  }

  private async assertConnectorDelivery(
    slotName: string,
    connectorName: string,
  ): Promise<void> {
    const [statusResponse, configResponse] = await Promise.all([
      fetch(`${this.connectorUrl}/connectors/${connectorName}/status`),
      fetch(`${this.connectorUrl}/connectors/${connectorName}/config`),
    ]);
    if (!statusResponse.ok || !configResponse.ok)
      throw new Error("recovery connector status or config is unavailable");
    const [status, config] = await Promise.all([
      statusResponse.json() as Promise<{
        connector?: { state?: string };
        tasks?: { state?: string }[];
      }>,
      configResponse.json() as Promise<Record<string, string>>,
    ]);
    if (
      status.connector?.state !== "RUNNING" ||
      status.tasks?.length !== 1 ||
      status.tasks[0]?.state !== "RUNNING" ||
      config["connector.class"] !==
        "io.debezium.connector.postgresql.PostgresConnector" ||
      config["slot.name"] !== slotName ||
      config["table.include.list"] !== "event_store.events" ||
      config["slot.drop.on.stop"] !== "false" ||
      config["slot.failover"] !== "true" ||
      config["snapshot.mode"] !== "initial" ||
      config["snapshot.select.statement.overrides"] !== "event_store.events" ||
      config["snapshot.select.statement.overrides.event_store.events"] !==
        "SELECT * FROM event_store.events ORDER BY event_number" ||
      config["lsn.flush.mode"] !== "connector" ||
      config["offset.mismatch.strategy"] !== "trust_slot" ||
      config["errors.tolerance"] !== "none" ||
      config["transforms.outbox.table.field.event.payload"] !==
        "event_envelope_kafka" ||
      config["transforms.outbox.route.topic.replacement"] !== "$1.events.v1" ||
      config["transforms.outbox.table.op.invalid.behavior"] !== "fatal" ||
      config["exactly.once.support"] !== "required"
    )
      throw new Error(
        "recovery connector does not prove canonical Kafka delivery",
      );
  }

  private async assertConsumerGroup(
    verification: RecoveryCutoverVerification,
  ): Promise<void> {
    const barriers = await this.pool.query<{
      partition_no: number;
      kafka_offset: string;
    }>(
      `SELECT i.partition_no,i.kafka_offset::text
         FROM projection_runtime.inbox i
         JOIN event_store.events e ON e.event_id=i.event_id
        WHERE i.projection_name=$1 AND i.generation_id=$2
          AND e.event_name='system.replaybarrier'
          AND e.event_envelope->'payload'->>'replayId'=$3`,
      [
        verification.projectionName,
        verification.generationId,
        verification.replayId,
      ],
    );
    if (barriers.rows.length !== kafkaPartitionCount)
      throw new Error("recovery projection has not recorded every barrier");
    const kafka = new KafkaJS.Kafka({ kafkaJS: { brokers: this.brokers } });
    const admin = kafka.admin();
    await admin.connect();
    try {
      const offsets = await admin.fetchOffsets({
        groupId: verification.consumerGroupId,
        topics: ["event-store.events.v1"],
      });
      const partitions = offsets[0]?.partitions ?? [];
      const committed = new Map(
        partitions.map((partition) => [
          partition.partition,
          BigInt(partition.offset),
        ]),
      );
      if (
        barriers.rows.some((barrier) => {
          const offset = committed.get(barrier.partition_no);
          return offset === undefined || offset <= BigInt(barrier.kafka_offset);
        })
      )
        throw new Error(
          "recovery projection consumer group has not committed every barrier",
        );
    } finally {
      await admin.disconnect();
    }
  }
}

/** Starts the durable half of a rebuild; activation remains deliberately separate. */
export async function startReplay(
  options: ReplayStartOptions,
): Promise<ReplayBarrier[]> {
  const coordinatorPool = new Pool({
    connectionString: options.coordinatorDatabaseUrl,
  });
  const appendPool = new Pool({ connectionString: options.appendDatabaseUrl });
  try {
    const coordinator = new ReplayCoordinator(
      coordinatorPool,
      options.connectorUrl,
      options.brokers,
      options.replicationFactor,
    );
    await coordinator.createGeneration(options.identity);
    await coordinator.deployConnector(
      options.identity,
      replayConnectorConfig(
        options.identity.replayId,
        options.connectorDatabase,
      ),
    );
    return await appendReplayBarriers(
      new PostgresEventStore(appendPool),
      options.identity.replayId,
    );
  } finally {
    await coordinatorPool.end();
    await appendPool.end();
  }
}

/**
 * Rebuilds a lost CDC cursor from a durable table snapshot. The caller must
 * keep append admission closed until `RecoveryCutoverCoordinator.activate()`
 * verifies barriers, the consumer group, and the connector configuration.
 */
export async function startRecovery(
  options: RecoveryStartOptions,
): Promise<ReplayBarrier[]> {
  const coordinatorPool = new Pool({
    connectionString: options.coordinatorDatabaseUrl,
  });
  const appendPool = new Pool({ connectionString: options.appendDatabaseUrl });
  const slotName = recoverySlotName(options.identity.replayId);
  const connectorName = recoveryConnectorName(options.identity.replayId);
  const connectorConfig = recoveryConnectorConfig(
    options.identity.replayId,
    options.connectorDatabase,
  );
  try {
    await ensureRecoverySlot(coordinatorPool, slotName);
    await ensureRecoveryConnector(
      options.connectorUrl,
      connectorName,
      connectorConfig,
    );
    await waitForRecoveryConnector(
      coordinatorPool,
      options.connectorUrl,
      connectorName,
      slotName,
    );
    return await appendReplayBarriers(
      new PostgresEventStore(appendPool),
      options.identity.replayId,
    );
  } finally {
    await coordinatorPool.end();
    await appendPool.end();
  }
}

async function ensureRecoverySlot(pool: Pool, slotName: string): Promise<void> {
  const existing = await pool.query<{
    plugin: string;
    failover: boolean;
    temporary: boolean;
    invalidation_reason: string | null;
    restart_lsn: string | null;
  }>(
    `SELECT plugin,failover,temporary,invalidation_reason,restart_lsn::text
       FROM pg_replication_slots WHERE slot_name=$1`,
    [slotName],
  );
  if (existing.rows[0] === undefined) {
    try {
      await pool.query(
        "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)",
        [slotName],
      );
    } catch (error) {
      if ((error as { code?: string }).code !== "42710") throw error;
    }
  }
  const slot = await pool.query<{
    plugin: string;
    failover: boolean;
    temporary: boolean;
    invalidation_reason: string | null;
    restart_lsn: string | null;
  }>(
    `SELECT plugin,failover,temporary,invalidation_reason,restart_lsn::text
       FROM pg_replication_slots WHERE slot_name=$1`,
    [slotName],
  );
  const value = slot.rows[0];
  if (
    value === undefined ||
    value.plugin !== "pgoutput" ||
    value.failover !== true ||
    value.temporary !== false ||
    value.invalidation_reason !== null ||
    value.restart_lsn === null
  )
    throw new Error("existing recovery slot is not safe to resume");
}

function assertRecoveryConnectorConfig(
  actual: Record<string, string>,
  expected: Record<string, string>,
): void {
  for (const [key, value] of Object.entries(expected))
    if (actual[key] !== value)
      throw new Error("existing recovery connector configuration is unsafe");
}

async function ensureRecoveryConnector(
  connectorUrl: string,
  connectorName: string,
  config: Record<string, string>,
): Promise<void> {
  const existing = await fetch(
    `${connectorUrl}/connectors/${connectorName}/config`,
  );
  if (existing.ok) {
    assertRecoveryConnectorConfig(
      (await existing.json()) as Record<string, string>,
      config,
    );
    return;
  }
  if (existing.status !== 404)
    throw new Error(
      `recovery connector lookup failed: ${await existing.text()}`,
    );
  const created = await fetch(
    `${connectorUrl}/connectors/${connectorName}/config`,
    {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(config),
    },
  );
  if (!created.ok)
    throw new Error(
      `recovery connector creation failed: ${await created.text()}`,
    );
}

async function waitForRecoveryConnector(
  pool: Pool,
  connectorUrl: string,
  connectorName: string,
  slotName: string,
): Promise<void> {
  const deadline = Date.now() + 60_000;
  while (Date.now() < deadline) {
    const [response, slot] = await Promise.all([
      fetch(`${connectorUrl}/connectors/${connectorName}/status`),
      pool.query<{ active: boolean }>(
        "SELECT active FROM pg_replication_slots WHERE slot_name=$1",
        [slotName],
      ),
    ]);
    if (response.ok) {
      const status = (await response.json()) as {
        connector?: { state?: string };
        tasks?: { state?: string }[];
      };
      if (
        status.connector?.state === "RUNNING" &&
        status.tasks?.length === 1 &&
        status.tasks[0]?.state === "RUNNING" &&
        slot.rows[0]?.active === true
      )
        return;
    }
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
  throw new Error(`recovery connector ${connectorName} did not become ready`);
}

/** Recovery CDC streams a full snapshot and then canonical live events. */
export function recoveryConnectorConfig(
  recoveryId: string,
  database: {
    hostname: string;
    port: number;
    user: string;
    password: string;
    dbname: string;
  },
): Record<string, string> {
  assertRecoveryId(recoveryId);
  const prefix = recoveryConnectorName(recoveryId);
  return {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "database.hostname": database.hostname,
    "database.port": String(database.port),
    "database.user": database.user,
    "database.password": database.password,
    "database.dbname": database.dbname,
    "topic.prefix": prefix,
    "plugin.name": "pgoutput",
    "publication.name": "event_store_events",
    "publication.autocreate.mode": "disabled",
    "slot.name": recoverySlotName(recoveryId),
    "slot.drop.on.stop": "false",
    "slot.failover": "true",
    "schema.include.list": "event_store",
    "table.include.list": "event_store.events",
    "snapshot.mode": "initial",
    "snapshot.select.statement.overrides": "event_store.events",
    "snapshot.select.statement.overrides.event_store.events":
      "SELECT * FROM event_store.events ORDER BY event_number",
    "poll.interval.ms": "5",
    "lsn.flush.mode": "connector",
    "offset.mismatch.strategy": "trust_slot",
    "exactly.once.support": "required",
    "transaction.boundary": "poll",
    "errors.tolerance": "none",
    predicates: "isCanonicalEvents",
    "predicates.isCanonicalEvents.type":
      "org.apache.kafka.connect.transforms.predicates.TopicNameMatches",
    "predicates.isCanonicalEvents.pattern": `${prefix}\\.event_store\\.events`,
    transforms: "outbox",
    "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
    "transforms.outbox.predicate": "isCanonicalEvents",
    "transforms.outbox.table.field.event.id": "event_id",
    "transforms.outbox.table.field.event.key": "partition_key",
    "transforms.outbox.table.field.event.type": "event_name",
    "transforms.outbox.table.field.event.payload": "event_envelope_kafka",
    "transforms.outbox.table.field.event.timestamp": "recorded_at_kafka",
    "transforms.outbox.route.by.field": "topic_route",
    "transforms.outbox.route.topic.regex": "(.*)",
    "transforms.outbox.route.topic.replacement": "$1.events.v1",
    "transforms.outbox.table.expand.json.payload": "false",
    "transforms.outbox.table.op.invalid.behavior": "fatal",
    "transforms.outbox.table.fields.additional.placement":
      "event_id:header:id,event_name:header:type,envelope_sha256:header:envelopeHash,namespace:header:namespace,aggregate_type:header:aggregateType,stream_revision:header:streamRevision",
  };
}

export function replayConnectorConfig(
  replayId: string,
  database: {
    hostname: string;
    port: number;
    user: string;
    password: string;
    dbname: string;
  },
): Record<string, string> {
  assertReplayId(replayId);
  return {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "database.hostname": database.hostname,
    "database.port": String(database.port),
    "database.user": database.user,
    "database.password": database.password,
    "database.dbname": database.dbname,
    "topic.prefix": `event-store-replay-${replayId}`,
    "plugin.name": "pgoutput",
    "publication.name": "event_store_events",
    "publication.autocreate.mode": "disabled",
    "slot.name": replaySlotName(replayId),
    "slot.drop.on.stop": "false",
    "schema.include.list": "event_store",
    "table.include.list": "event_store.events",
    "snapshot.mode": "initial",
    "snapshot.select.statement.overrides": "event_store.events",
    "snapshot.select.statement.overrides.event_store.events":
      "SELECT * FROM event_store.events ORDER BY event_number",
    "exactly.once.support": "required",
    "transaction.boundary": "poll",
    transforms: "outbox",
    "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
    "transforms.outbox.table.field.event.id": "event_id",
    "transforms.outbox.table.field.event.key": "partition_key",
    "transforms.outbox.table.field.event.type": "event_name",
    "transforms.outbox.table.field.event.payload": "event_envelope_kafka",
    "transforms.outbox.table.field.event.timestamp": "recorded_at_kafka",
    "transforms.outbox.route.by.field": "topic_route",
    "transforms.outbox.route.topic.replacement": replayTopicName(replayId),
    "transforms.outbox.table.expand.json.payload": "false",
    "transforms.outbox.table.op.invalid.behavior": "fatal",
    "transforms.outbox.table.fields.additional.placement":
      "event_id:header:id,event_name:header:type,envelope_sha256:header:envelopeHash,namespace:header:namespace,aggregate_type:header:aggregateType,stream_revision:header:streamRevision",
  };
}

export async function loadReplayVerification(
  moduleSpecifier: string,
  identity: ReplayIdentity,
): Promise<ReplayVerification> {
  const module = (await import(
    moduleSpecifier
  )) as Partial<ReplayVerificationModule>;
  if (typeof module.createReplayVerification !== "function")
    throw new Error(
      "REPLAY_VERIFICATION_MODULE must export createReplayVerification(identity)",
    );
  const verification = await module.createReplayVerification(identity);
  if (
    typeof verification.consumerGroupId !== "string" ||
    verification.consumerGroupId.length === 0 ||
    typeof verification.kafkaLag !== "function" ||
    typeof verification.checksums !== "function"
  )
    throw new Error(
      "createReplayVerification(identity) returned an invalid replay verification adapter",
    );
  return verification;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const action = process.env.REPLAY_ACTION;
  const replayId = process.env.REPLAY_ID;
  const coordinatorDatabaseUrl = process.env.REPLAY_COORDINATOR_DATABASE_URL;
  const connectorUrl = process.env.CONNECT_URL;
  const brokers = process.env.KAFKA_BROKERS?.split(",");
  const projectionName = process.env.REPLAY_PROJECTION_NAME;
  const generationId = process.env.REPLAY_GENERATION_ID;
  if (
    (action !== "start" &&
      action !== "activate" &&
      action !== "recovery-start" &&
      action !== "recovery-activate") ||
    replayId === undefined ||
    coordinatorDatabaseUrl === undefined ||
    connectorUrl === undefined ||
    brokers === undefined ||
    projectionName === undefined ||
    generationId === undefined
  )
    throw new Error(
      "REPLAY_ACTION=start|activate|recovery-start|recovery-activate, REPLAY_ID, REPLAY_COORDINATOR_DATABASE_URL, CONNECT_URL, KAFKA_BROKERS, REPLAY_PROJECTION_NAME and REPLAY_GENERATION_ID are required",
    );
  const identity = { replayId, projectionName, generationId };
  if (action === "start" || action === "recovery-start") {
    const raw = process.env.REPLAY_DATABASE_JSON;
    const appendDatabaseUrl = process.env.REPLAY_APPEND_DATABASE_URL;
    if (raw === undefined || appendDatabaseUrl === undefined)
      throw new Error(
        "REPLAY_DATABASE_JSON and REPLAY_APPEND_DATABASE_URL are required for REPLAY_ACTION=start",
      );
    const options = {
      identity,
      coordinatorDatabaseUrl,
      appendDatabaseUrl,
      connectorUrl,
      brokers,
      connectorDatabase: JSON.parse(raw) as Parameters<
        typeof replayConnectorConfig
      >[1],
    };
    const barriers =
      action === "start"
        ? await startReplay(options)
        : await startRecovery(options);
    console.log(JSON.stringify({ action, ...identity, barriers }, null, 2));
  } else {
    const verificationModule = process.env.REPLAY_VERIFICATION_MODULE;
    if (verificationModule === undefined)
      throw new Error(
        "REPLAY_VERIFICATION_MODULE is required for REPLAY_ACTION=activate",
      );
    const pool = new Pool({ connectionString: coordinatorDatabaseUrl });
    const coordinator = new ReplayCoordinator(pool, connectorUrl, brokers);
    try {
      const verification = await loadReplayVerification(
        verificationModule,
        identity,
      );
      if (action === "activate") {
        await coordinator.activate(identity, verification);
        await coordinator.teardown(identity);
      } else {
        const rawBudget = process.env.RECOVERY_WAL_BUDGET_BYTES;
        if (rawBudget === undefined)
          throw new Error(
            "RECOVERY_WAL_BUDGET_BYTES is required for REPLAY_ACTION=recovery-activate",
          );
        await new RecoveryCutoverCoordinator(
          pool,
          connectorUrl,
          brokers,
        ).activate(
          recoverySlotName(replayId),
          recoveryConnectorName(replayId),
          BigInt(rawBudget),
          {
            projectionName,
            generationId,
            replayId,
            consumerGroupId: verification.consumerGroupId,
            kafkaLag: verification.kafkaLag,
          },
        );
      }
    } finally {
      await pool.end();
    }
    console.log(
      JSON.stringify({ action, ...identity, status: "active" }, null, 2),
    );
  }
}
