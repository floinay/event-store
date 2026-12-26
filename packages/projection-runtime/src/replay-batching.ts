import type { KafkaJS } from "@confluentinc/kafka-javascript";
import type { ConsumedRecord, ProjectionBatchResult } from "./index.js";
import {
  ProjectionCrashError,
  ProjectionGenerationError,
  ProjectionGapError,
  ProjectionRebalanceError,
} from "./index.js";

/** Opt-in only for a dedicated replay consumer and its building generation. */
export interface KafkaReplayBatchOptions {
  /** Default 128; between 2 and 1000 records per transaction. */
  maxRecords?: number;
  /** Sum of key and value bytes, default 16 MiB, maximum 64 MiB. */
  maxPayloadBytes?: number;
}

export function replayBatchLimits(options: KafkaReplayBatchOptions): {
  maxRecords: number;
  maxPayloadBytes: number;
} {
  const maxRecords = options.maxRecords ?? 128;
  const maxPayloadBytes = options.maxPayloadBytes ?? 16 * 1024 * 1024;
  if (!Number.isSafeInteger(maxRecords) || maxRecords < 2 || maxRecords > 1_000)
    throw new RangeError("replay maxRecords must be between 2 and 1000");
  if (
    !Number.isSafeInteger(maxPayloadBytes) ||
    maxPayloadBytes < 1 ||
    maxPayloadBytes > 64 * 1024 * 1024
  )
    throw new RangeError(
      "replay maxPayloadBytes must be between 1 byte and 64 MiB",
    );
  return { maxRecords, maxPayloadBytes };
}

/**
 * Select only the dense valid prefix at the durable checkpoint. A gap,
 * tombstone, missing key or over-budget record belongs to the adapter's
 * existing individual-record path; the batch helper never infers a gap.
 */
export function selectReplayBatch(
  messages: readonly KafkaJS.KafkaMessage[],
  startIndex: number,
  expectedOffset: bigint,
  limits: ReturnType<typeof replayBatchLimits>,
): readonly KafkaJS.KafkaMessage[] {
  const selected: KafkaJS.KafkaMessage[] = [];
  let bytes = 0;
  for (
    let index = startIndex;
    index < messages.length && selected.length < limits.maxRecords;
    index++
  ) {
    const message = messages[index]!;
    if (
      BigInt(message.offset) !== expectedOffset + BigInt(selected.length) ||
      message.key === null ||
      message.value === null
    )
      break;
    bytes += message.key.length + message.value.length;
    if (bytes > limits.maxPayloadBytes) break;
    selected.push(message);
  }
  return selected;
}

export function isProjectionControlError(error: unknown): boolean {
  return (
    error instanceof ProjectionCrashError ||
    error instanceof ProjectionRebalanceError ||
    error instanceof ProjectionGenerationError
  );
}

/**
 * Keep durable processing and transport acknowledgement distinct. An ordinary
 * processing error permits the caller to re-read the durable checkpoint and
 * use its existing individual retry path. An acknowledgement error after a
 * successful DB commit must propagate, never become a business-event failure.
 */
export async function tryReplayBatch(
  records: readonly ConsumedRecord[],
  persist: (
    records: readonly ConsumedRecord[],
  ) => Promise<ProjectionBatchResult>,
  acknowledge: (nextOffset: bigint) => Promise<void>,
): Promise<"committed" | "fallback"> {
  if (records.length < 2)
    throw new TypeError("replay batch requires at least two records");
  let result: ProjectionBatchResult;
  try {
    result = await persist(records);
  } catch (error) {
    if (isProjectionControlError(error)) throw error;
    return "fallback";
  }
  if (result.nextOffset < records.at(-1)!.offset + 1n)
    throw new ProjectionGapError(
      "replay batch returned an incomplete durable checkpoint",
    );
  await acknowledge(result.nextOffset);
  return "committed";
}
