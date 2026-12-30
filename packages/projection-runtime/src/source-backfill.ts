import type { Pool, PoolClient } from "pg";
import {
  canonicalJson,
  partitionKey,
  StoredEventSchema,
} from "@event-store/contracts";
import {
  ProjectionCheckpointStore,
  ProjectionGenerationError,
  ProjectionIntegrityError,
  ProjectionHandlerTimeoutError,
  ProjectionTransactionRunner,
  type ConsumedRecord,
  type ProjectionHandler,
  type ProjectionIdentity,
} from "./index.js";

export interface SourceManifestProgress {
  readonly processed: bigint;
  readonly total: bigint;
  readonly ready: boolean;
}

export interface SourceBackfillOptions {
  /** Optional explicit expected source namespace; refuse a mismatched manifest. */
  readonly expectedNamespace?: string;
  readonly pageSize?: number;
  readonly transactionTimeoutMs?: number;
  /** Runs once as a DB transaction after every manifest row is durable. */
  readonly afterBootstrap?: (
    client: PoolClient,
    signal: AbortSignal,
  ) => Promise<void>;
}

interface Manifest {
  namespace: string;
  event_count: string;
  ready_at: Date | null;
}

/** Privileged capture. Never use an allocated event_number as a live cursor. */
export async function captureSourceManifest(
  operatorPool: Pool,
  identity: ProjectionIdentity,
  namespace: string,
  maxEvents = 100_000,
): Promise<bigint> {
  if (
    !Number.isSafeInteger(maxEvents) ||
    maxEvents < 1 ||
    maxEvents > 1_000_000
  )
    throw new RangeError("maxEvents must be 1..1000000");
  const { rows } = await operatorPool.query<{ event_count: string }>(
    "SELECT projection_runtime.capture_source_manifest($1,$2,$3,$4)::text AS event_count",
    [identity.name, identity.generationId, namespace, maxEvents],
  );
  return BigInt(rows[0]!.event_count);
}

/** A fixed-set source scan, not an automatic online Kafka handoff. */
export class SourceBackfill {
  readonly #identity: ProjectionIdentity;
  readonly #checkpoint: ProjectionCheckpointStore;
  readonly #pageSize: number;
  readonly #timeout: number;
  constructor(
    private readonly pool: Pool,
    private readonly runner: ProjectionTransactionRunner,
    private readonly apply: ProjectionHandler,
    private readonly options: SourceBackfillOptions = {},
  ) {
    this.#identity = runner.projectionIdentity;
    this.#checkpoint = new ProjectionCheckpointStore(pool, this.#identity);
    this.#pageSize = options.pageSize ?? 128;
    this.#timeout = options.transactionTimeoutMs ?? 30_000;
    if (
      !Number.isSafeInteger(this.#pageSize) ||
      this.#pageSize < 1 ||
      this.#pageSize > 1000
    )
      throw new RangeError("pageSize must be 1..1000");
    if (
      !Number.isSafeInteger(this.#timeout) ||
      this.#timeout < 1 ||
      this.#timeout > 300_000
    )
      throw new RangeError("transactionTimeoutMs must be 1..300000");
  }

  private async manifest(): Promise<Manifest> {
    const { rows } = await this.pool.query<Manifest>(
      "SELECT namespace,event_count::text,ready_at FROM projection_runtime.source_manifests WHERE projection_name=$1 AND generation_id=$2",
      [this.#identity.name, this.#identity.generationId],
    );
    if (!rows[0])
      throw new ProjectionIntegrityError(
        "capture source manifest before starting backfill",
      );
    if (
      this.options.expectedNamespace !== undefined &&
      rows[0].namespace !== this.options.expectedNamespace
    )
      throw new ProjectionIntegrityError(
        "source manifest namespace differs from expected projection namespace",
      );
    return rows[0];
  }

  /** Process at most one bounded page atomically; caller can resume after any failure. */
  async runPage(
    signal = new AbortController().signal,
  ): Promise<SourceManifestProgress> {
    signal.throwIfAborted();
    const manifest = await this.manifest();
    const total = BigInt(manifest.event_count);
    if (manifest.ready_at !== null)
      return { processed: total, total, ready: true };
    const topic = `source-manifest:${manifest.namespace}`;
    await this.#checkpoint.assertGeneration("building");
    const offset = await this.#checkpoint.ensureAtLowWatermark(topic, 0, 0n, {
      requireReplayBeginning: true,
    });
    if (offset > total)
      throw new ProjectionIntegrityError(
        "source checkpoint exceeds fixed manifest size",
      );
    if (offset < total) {
      const { rows } = await this.pool.query<{
        ordinal: string;
        event_envelope: unknown;
        envelope_sha256: string;
      }>(
        `SELECT m.ordinal::text,m.event_envelope,m.envelope_sha256 FROM projection_runtime.source_manifest_events m
         WHERE m.projection_name=$1 AND m.generation_id=$2 AND m.ordinal >= $3 ORDER BY m.ordinal LIMIT $4`,
        [
          this.#identity.name,
          this.#identity.generationId,
          offset.toString(),
          this.#pageSize,
        ],
      );
      const expected =
        total - offset < BigInt(this.#pageSize)
          ? Number(total - offset)
          : this.#pageSize;
      if (rows.length !== expected)
        throw new ProjectionIntegrityError(
          "source manifest page is incomplete",
        );
      const records = rows.map((row, index): ConsumedRecord => {
        const ordinal = BigInt(row.ordinal);
        const event = StoredEventSchema.parse(row.event_envelope);
        if (
          ordinal !== offset + BigInt(index) ||
          event.namespace !== manifest.namespace
        )
          throw new ProjectionIntegrityError(
            "source manifest ordinal or namespace mismatch",
          );
        return {
          topic,
          partition: 0,
          offset: ordinal,
          key: partitionKey(event),
          value: canonicalJson(row.event_envelope),
          headers: {
            id: event.eventId,
            type: event.eventName,
            namespace: event.namespace,
            aggregateType: event.aggregateType,
            streamRevision: event.streamRevision,
            envelopeHash: row.envelope_sha256,
          },
        };
      });
      const results = await this.runner.processBatch(records, this.apply, {
        requireBuildingGeneration: true,
        maxRecords: this.#pageSize,
        transactionTimeoutMs: this.#timeout,
        abortSignal: signal,
      });
      if (results.nextOffset > total)
        throw new ProjectionIntegrityError(
          "source checkpoint exceeds fixed manifest size",
        );
      if (results.nextOffset < total)
        return { processed: results.nextOffset, total, ready: false };
    }
    await this.finish(topic, total, signal);
    return { processed: total, total, ready: true };
  }

  private async finish(
    topic: string,
    total: bigint,
    signal: AbortSignal,
  ): Promise<void> {
    const client = await this.pool.connect();
    let discard = false;
    const hookAbort = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let rejectAbort!: (error: unknown) => void;
    const aborted = new Promise<never>((_, reject) => {
      rejectAbort = reject;
    });
    void aborted.catch(() => undefined);
    const abortHook = () => {
      hookAbort.abort();
      rejectAbort(signal.reason ?? new Error("source bootstrap aborted"));
    };
    if (signal.aborted) abortHook();
    else signal.addEventListener("abort", abortHook, { once: true });
    // A timeout may terminate the physical PostgreSQL connection.
    const absorbError = () => undefined;
    client.on("error", absorbError);
    try {
      signal.throwIfAborted();
      await client.query("BEGIN");
      await client.query("SELECT set_config('transaction_timeout',$1,true)", [
        `${this.#timeout}ms`,
      ]);
      const status = await client.query<{ status: string }>(
        "SELECT status FROM projection_runtime.generations WHERE projection_name=$1 AND generation_id=$2 FOR SHARE",
        [this.#identity.name, this.#identity.generationId],
      );
      if (status.rows[0]?.status !== "building")
        throw new ProjectionGenerationError(
          "source readiness requires a building generation",
        );
      const manifest = await client.query<{
        ready_at: Date | null;
        event_count: string;
      }>(
        "SELECT ready_at,event_count::text FROM projection_runtime.source_manifests WHERE projection_name=$1 AND generation_id=$2 FOR UPDATE",
        [this.#identity.name, this.#identity.generationId],
      );
      if (manifest.rows[0]?.event_count !== total.toString())
        throw new ProjectionIntegrityError("source manifest size changed");
      if (manifest.rows[0]?.ready_at === null) {
        const checkpoint = await client.query<{ next_offset: string }>(
          "SELECT next_offset::text FROM projection_runtime.checkpoints WHERE projection_name=$1 AND generation_id=$2 AND topic_name=$3 AND partition_no=0 FOR UPDATE",
          [this.#identity.name, this.#identity.generationId, topic],
        );
        if (checkpoint.rows[0]?.next_offset !== total.toString())
          throw new ProjectionIntegrityError(
            "source manifest has unprocessed rows",
          );
        signal.throwIfAborted();
        if (this.options.afterBootstrap) {
          const timeout = new Promise<never>((_, reject) => {
            timer = setTimeout(() => {
              hookAbort.abort();
              reject(
                new ProjectionHandlerTimeoutError(
                  "afterBootstrap exceeded transaction timeout",
                ),
              );
            }, this.#timeout);
          });
          try {
            await Promise.race([
              this.options.afterBootstrap(client, hookAbort.signal),
              timeout,
              aborted,
            ]);
          } finally {
            if (timer !== undefined) clearTimeout(timer);
            timer = undefined;
          }
        }
        signal.throwIfAborted();
        await client.query(
          "UPDATE projection_runtime.source_manifests SET ready_at=clock_timestamp() WHERE projection_name=$1 AND generation_id=$2",
          [this.#identity.name, this.#identity.generationId],
        );
      }
      signal.throwIfAborted();
      await client.query("COMMIT");
    } catch (error) {
      discard =
        (error as { code?: unknown }).code === "25P04" ||
        hookAbort.signal.aborted ||
        signal.aborted;
      await client.query("ROLLBACK").catch(() => {
        discard = true;
      });
      throw error;
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      signal.removeEventListener("abort", abortHook);
      if (discard)
        client.release(new Error("source bootstrap transaction interrupted"));
      else {
        client.off("error", absorbError);
        client.release();
      }
    }
  }
}
