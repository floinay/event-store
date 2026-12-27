import { createHash } from "node:crypto";
import type { Pool } from "pg";
import {
  ProjectionFailureReporter,
  ProjectionGenerationError,
  ProjectionIntegrityError,
  ProjectionRetentionError,
  ProjectionRebalanceError,
  type ConsumedRecord,
  type ProjectionBatchOptions,
  type ProjectionBatchResult,
  ProjectionCheckpointStore,
  type ProjectionHandler,
  type ProjectionIdentity,
  type ProjectionProcessOptions,
  type ProjectionRecordResult,
  type ProjectionTransactionRunner,
} from "./index.js";
import { KafkaProjectionRunner, type KafkaProjectionConfig } from "./kafka.js";
import { isProjectionControlError } from "./replay-batching.js";

export class ProjectionTransportEpochError extends Error {
  readonly code = "projection_source_epoch_mismatch";
}

/** Bind a new checkpoint namespace to an explicitly supplied cluster epoch.
 * Refuse unknown legacy offsets and changed clusters, never reinterpret them.
 * The caller must verify epoch against its transport control plane. */
export async function bindProjectionTransportEpoch(
  pool: Pool,
  identity: ProjectionIdentity,
  topic: string,
  clusterEpoch: string,
): Promise<void> {
  if (
    clusterEpoch.length === 0 ||
    clusterEpoch.length > 256 ||
    topic.length === 0
  )
    throw new TypeError("cluster epoch and topic are required");
  const client = await pool.connect();
  let rollbackFailed = false;
  try {
    await client.query("BEGIN");
    // Serialize first binding with generation-fenced projection transactions.
    const locked = await client.query<{ status: string }>(
      "SELECT status FROM projection_runtime.generations WHERE projection_name=$1 AND generation_id=$2 FOR UPDATE",
      [identity.name, identity.generationId],
    );
    if (locked.rows[0]?.status !== "active")
      throw new ProjectionGenerationError(
        "shared live transport requires an active generation",
      );
    await client.query(
      `INSERT INTO projection_runtime.transport_epochs(projection_name,generation_id,topic_name,cluster_epoch)
       SELECT $1,$2,$3,$4 WHERE NOT EXISTS (SELECT 1 FROM projection_runtime.checkpoints WHERE projection_name=$1 AND generation_id=$2 AND topic_name=$3)
       ON CONFLICT DO NOTHING`,
      [identity.name, identity.generationId, topic, clusterEpoch],
    );
    const { rows } = await client.query<{ cluster_epoch: string }>(
      "SELECT cluster_epoch FROM projection_runtime.transport_epochs WHERE projection_name=$1 AND generation_id=$2 AND topic_name=$3",
      [identity.name, identity.generationId, topic],
    );
    if (rows[0]?.cluster_epoch !== clusterEpoch)
      throw new ProjectionTransportEpochError(
        rows[0] === undefined
          ? "existing checkpoint has no verified transport epoch; use a rebuilt generation"
          : "transport epoch changed; use a rebuilt generation",
      );
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => {
      rollbackFailed = true;
    });
    throw error;
  } finally {
    client.release(rollbackFailed);
  }
}

export interface SharedProjectionTarget {
  readonly runner: Pick<
    ProjectionTransactionRunner,
    "projectionIdentity" | "process"
  >;
  readonly checkpoint: Pick<
    ProjectionCheckpointStore,
    | "projectionIdentity"
    | "assertGeneration"
    | "nextOffset"
    | "ensureAtLowWatermark"
  >;
  readonly apply: ProjectionHandler;
}

export class SharedProjectionTargetError extends Error {
  constructor(
    readonly target: ProjectionIdentity,
    cause: unknown,
  ) {
    super(
      `projection ${target.name}/${target.generationId} failed: ${cause instanceof Error ? cause.message : String(cause)}`,
      { cause },
    );
  }
}

function key(identity: ProjectionIdentity): string {
  return JSON.stringify([identity.name, identity.generationId]);
}

/** Fan out one ordered record to independent projection transactions.
 * Transport progress is the minimum durable position. Partial fanout commits
 * are safe: the next delivery retries the lagging target and deduplicates the rest. */
export class SharedProjectionFanout {
  readonly #targets: readonly SharedProjectionTarget[];
  readonly #bound = new Map<string, Promise<void>>();
  constructor(
    readonly projectionIdentity: ProjectionIdentity,
    targets: readonly SharedProjectionTarget[],
    private readonly bind: (
      target: ProjectionIdentity,
      topic: string,
    ) => Promise<void>,
  ) {
    if (targets.length < 1 || targets.length > 256)
      throw new RangeError("shared targets must be 1..256");
    const seen = new Set<string>();
    for (const target of targets) {
      const identity = key(target.runner.projectionIdentity);
      if (
        seen.has(identity) ||
        identity === key(projectionIdentity) ||
        identity !== key(target.checkpoint.projectionIdentity)
      )
        throw new ProjectionIntegrityError(
          "shared targets must be unique and use matching durable identities",
        );
      seen.add(identity);
    }
    this.#targets = Object.freeze(
      targets.map((target) => Object.freeze({ ...target })),
    );
  }
  async assertGeneration(status: "building" | "active"): Promise<void> {
    if (status !== "active")
      throw new ProjectionGenerationError("shared fanout is live-only");
    for (const target of this.#targets)
      await target.checkpoint.assertGeneration("active");
  }
  private async assertBound(topic: string): Promise<void> {
    let binding = this.#bound.get(topic);
    if (binding === undefined) {
      binding = (async () => {
        for (const target of this.#targets)
          await this.bind(target.runner.projectionIdentity, topic);
      })();
      this.#bound.set(topic, binding);
    }
    try {
      await binding;
    } catch (error) {
      if (this.#bound.get(topic) === binding) this.#bound.delete(topic);
      throw error;
    }
  }
  async ensureAtLowWatermark(
    topic: string,
    partition: number,
    low: bigint,
    options: { requireReplayBeginning?: boolean } = {},
  ): Promise<bigint> {
    if (options.requireReplayBeginning)
      throw new ProjectionGenerationError("shared fanout is live-only");
    await this.assertGeneration("active");
    await this.assertBound(topic);
    // Never silently begin fresh generations at a truncated low watermark.
    // If a target lacks a handoff checkpoint it requires the full retained log.
    const offsets: bigint[] = [];
    for (const target of this.#targets)
      offsets.push(
        await target.checkpoint.ensureAtLowWatermark(topic, partition, low, {
          requireReplayBeginning: true,
        }),
      );
    return offsets.reduce((a, b) => (a < b ? a : b));
  }
  async nextOffset(
    topic: string,
    partition: number,
  ): Promise<bigint | undefined> {
    const stores = this.#targets.map((target) => target.checkpoint);
    if (stores.every((store) => store instanceof ProjectionCheckpointStore))
      return ProjectionCheckpointStore.minimumNextOffset(
        stores,
        topic,
        partition,
      );
    const offsets = await Promise.all(
      stores.map((store) => store.nextOffset(topic, partition)),
    );
    if (offsets.some((offset) => offset === undefined)) return undefined;
    return (offsets as bigint[]).reduce((a, b) => (a < b ? a : b));
  }
  async process(
    record: ConsumedRecord,
    _unused: ProjectionHandler,
    options: ProjectionProcessOptions = {},
  ): Promise<ProjectionRecordResult> {
    if (options.requireBuildingGeneration)
      throw new ProjectionGenerationError("shared fanout is live-only");
    await this.assertBound(record.topic);
    let processed = false;
    for (const target of this.#targets) {
      if (options.abortSignal?.aborted)
        throw new ProjectionRebalanceError(
          "shared projection assignment was revoked",
        );
      try {
        const result = await target.runner.process(record, target.apply, {
          ...options,
          requireActiveGeneration: true,
        });
        if (result === "processed") processed = true;
      } catch (error) {
        if (
          isProjectionControlError(error) ||
          error instanceof ProjectionRetentionError
        )
          throw error;
        throw new SharedProjectionTargetError(
          target.runner.projectionIdentity,
          error,
        );
      }
    }
    return processed ? "processed" : "duplicate";
  }
  /** Compatibility with the existing adapter; shared live fanout does not use replay batches. */
  async processBatch(
    _records: readonly ConsumedRecord[],
    _apply: ProjectionHandler,
    _options: ProjectionBatchOptions,
  ): Promise<ProjectionBatchResult> {
    throw new ProjectionGenerationError(
      "shared fanout does not support replay batches",
    );
  }
}

export interface SharedKafkaProjectionConfig
  extends Omit<
    KafkaProjectionConfig,
    "replayBatch" | "requireActiveGeneration"
  > {
  /** Verified stable identity of the broker cluster, not a bootstrap address. */
  clusterEpoch: string;
  /** Stable synthetic group identity for failure reporting, not a target. */
  deliveryIdentity: ProjectionIdentity;
}

/** Reuse the tested Kafka adapter's assignment/seek/heartbeat/ack/DLQ path.
 * Every registered member has an independent generation, inbox and checkpoint.
 * Membership is fixed for a running group; changes require coordinated replay. */
export async function createSharedKafkaProjectionRunner(
  pool: Pool,
  config: SharedKafkaProjectionConfig,
  targets: readonly SharedProjectionTarget[],
): Promise<KafkaProjectionRunner> {
  const { clusterEpoch, deliveryIdentity, ...transport } = config;
  const fanout = new SharedProjectionFanout(
    deliveryIdentity,
    targets,
    (identity, topic) =>
      bindProjectionTransportEpoch(pool, identity, topic, clusterEpoch),
  );
  // Membership is immutable for a consumer group. Without this proof, two
  // worker deployments could get disjoint partitions and different targets.
  const membership = createHash("sha256")
    .update(
      JSON.stringify(
        targets.map((target) => key(target.runner.projectionIdentity)).sort(),
      ),
    )
    .digest("hex");
  await pool.query(
    `INSERT INTO projection_runtime.shared_transport_groups(group_id,topic_name,cluster_epoch,delivery_name,delivery_generation,members_sha256)
      VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`,
    [
      transport.groupId,
      transport.topic,
      clusterEpoch,
      deliveryIdentity.name,
      deliveryIdentity.generationId,
      membership,
    ],
  );
  const { rows } = await pool.query<{
    cluster_epoch: string;
    delivery_name: string;
    delivery_generation: string;
    members_sha256: string;
  }>(
    "SELECT cluster_epoch,delivery_name,delivery_generation::text,members_sha256 FROM projection_runtime.shared_transport_groups WHERE group_id=$1 AND topic_name=$2",
    [transport.groupId, transport.topic],
  );
  const group = rows[0];
  if (
    group?.cluster_epoch !== clusterEpoch ||
    group.delivery_name !== deliveryIdentity.name ||
    group.delivery_generation !== deliveryIdentity.generationId ||
    group.members_sha256 !== membership
  )
    throw new ProjectionTransportEpochError(
      "shared group membership or transport epoch changed; use a new coordinated consumer group",
    );
  return new KafkaProjectionRunner(
    { ...transport, requireActiveGeneration: true },
    fanout,
    async () => undefined,
    fanout,
    new ProjectionFailureReporter(pool, deliveryIdentity),
  );
}
