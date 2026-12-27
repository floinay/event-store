import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createHash } from "node:crypto";
import { writeFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { resolve } from "node:path";
import {
  canonicalJson,
  partitionKey,
  uuidv7,
  type StoredEvent,
} from "@event-store/contracts";
import {
  ProjectionCheckpointStore,
  ProjectionTransactionRunner,
  updateProjectionRows,
  type ConsumedRecord,
  type RowMutation,
} from "@event-store/projection-runtime";
import type { Pool, PoolClient } from "pg";
import { EventStoreStack } from "../fixtures/event-store-stack.js";

const suite =
  process.env.RUN_ROW_BENCHMARK === "true" ? describe : describe.skip;
const attribution = process.env.ROW_CPU_ATTRIBUTION === "true";
const iterations = attribution ? 240 : 40,
  repeats = attribution ? 2 : 3,
  warmup = attribution ? 80 : 5;
const profiles = attribution ? [20] : [1, 20, 100];
function record(offset: number): ConsumedRecord {
  const event: StoredEvent = {
    eventId: uuidv7(),
    namespace: "benchmark",
    aggregateType: "Stock",
    aggregateId: uuidv7(),
    streamRevision: "1",
    eventNumber: String(offset + 1),
    eventName: "stock.changed",
    schemaVersion: 1,
    occurredAt: "2026-01-01T00:00:00.000Z",
    recordedAt: "2026-01-01T00:00:00.000Z",
    producerService: "synthetic-benchmark",
    context: {
      requestId: uuidv7(),
      correlationId: uuidv7(),
      causationId: null,
      actor: { kind: "service", subjectRef: "synthetic-benchmark" },
    },
    payload: {},
  };
  const value = canonicalJson(event);
  return {
    topic: "synthetic-benchmark",
    partition: 0,
    offset: BigInt(offset),
    key: partitionKey(event),
    value,
    headers: {
      id: event.eventId,
      type: event.eventName,
      envelopeHash: createHash("sha256").update(value).digest("hex"),
      namespace: event.namespace,
      aggregateType: event.aggregateType,
      streamRevision: event.streamRevision,
    },
  };
}
function mutations(index: number, size: number): RowMutation[] {
  return Array.from({ length: size }, (_, row) => {
    if (attribution) {
      const stream = index % 64,
        pass = Math.floor(index / 64);
      const entityId = `stream-${stream}-row-${row}`;
      return pass > 0 && pass % 3 === 0 && row % 3 === 0
        ? { entityId, kind: "delete" }
        : {
            entityId,
            kind: "upsert",
            state: {
              quantity: index + row,
              payload: "x".repeat(128),
              flag: row % 2 === 0,
            },
          };
    }
    const entityId = `row-${index % 5}-${row}`;
    return index >= 5 && index % 3 === 0 && row % 3 === 0
      ? { entityId, kind: "delete" }
      : {
          entityId,
          kind: "upsert",
          state: {
            quantity: index + row,
            payload: "x".repeat(128),
            flag: row % 2 === 0,
          },
        };
  });
}
function percentile(values: number[], q: number): number {
  return values.toSorted((a, b) => a - b)[
    Math.min(values.length - 1, Math.ceil(values.length * q) - 1)
  ]!;
}
type Update = typeof updateProjectionRows;
interface Result {
  profile: number;
  repeat: number;
  variant: string;
  records: number;
  mutations: number;
  elapsedMs: number;
  recordsPerSecond: number;
  mutationsPerSecond: number;
  p50: number;
  p95: number;
  p99: number;
  mean: number;
  statementCount: number;
  walBytes: string;
  harnessCpuMs: number;
  postgresCpuMs?: number | null;
  harnessRssBefore: number;
  harnessRssAfter: number;
  digest: string;
  rowCount: number;
  journalCount: number;
}
suite("bounded synthetic incremental projection mutation benchmark", () => {
  const stack = new EventStoreStack();
  let pool: Pool;
  beforeAll(async () => {
    await stack.start();
    pool = await stack.pool();
  }, 180_000);
  afterAll(async () => {
    await pool?.end();
    await stack.stop();
  }, 60_000);
  it("compares identical transaction-runner workloads and verifies identical row + journal state", async () => {
    const baselinePath = process.env.ROW_BENCHMARK_BASELINE_MODULE;
    if (!baselinePath)
      throw new Error(
        "set ROW_BENCHMARK_BASELINE_MODULE to a separately built public baseline .mjs",
      );
    const baseline = (
      (await import(pathToFileURL(resolve(baselinePath)).href)) as {
        updateProjectionRows: Update;
      }
    ).updateProjectionRows;
    const policy = { retainedChanges: 100_000, hardLimit: 1_000_000 };
    const results: Result[] = [];
    async function run(
      profile: number,
      repeat: number,
      variant: string,
      update: Update,
    ): Promise<Result> {
      const identity = {
        name: `row-benchmark-${variant}-${profile}-${repeat}`,
        generationId: uuidv7(),
      };
      const scope = "warehouse";
      await pool.query(
        "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'active',clock_timestamp())",
        [identity.name, identity.generationId],
      );
      const checkpoints = new ProjectionCheckpointStore(pool, identity);
      await checkpoints.ensureAtLowWatermark("synthetic-benchmark", 0, 0n);
      const runner = new ProjectionTransactionRunner(pool, identity, (e) => e);
      let statementCount = 0;
      let measuring = false;
      const execute = (index: number) =>
        runner.process(
          record(index),
          async (client) => {
            const counter = new Proxy(client, {
              get(target, key, receiver) {
                if (key === "query")
                  return (...args: unknown[]) => {
                    if (measuring) statementCount++;
                    return Reflect.apply(target.query, target, args);
                  };
                return Reflect.get(target, key, receiver);
              },
            }) as PoolClient;
            await update(
              counter,
              identity,
              scope,
              async () => mutations(index, profile),
              {
                ...policy,
                mutationStrategy:
                  variant === "candidate" ? "batched" : "per-row",
              },
            );
          },
          { requireActiveGeneration: true },
        );
      for (let index = 0; index < warmup; index++) await execute(index);
      const before = await pool.query<{ lsn: string }>(
        "SELECT pg_current_wal_insert_lsn()::text AS lsn",
      );
      const pgCpuBefore = attribution
        ? (await stack.benchmarkCgroupCounters()).postgres?.cpuUsec
        : null;
      const harnessRssBefore = process.memoryUsage().rss,
        cpuStart = process.cpuUsage(),
        start = performance.now();
      const samples: number[] = [];
      measuring = true;
      for (let index = warmup; index < warmup + iterations; index++) {
        const began = performance.now();
        await execute(index);
        samples.push(performance.now() - began);
      }
      measuring = false;
      const elapsedMs = performance.now() - start,
        cpu = process.cpuUsage(cpuStart),
        harnessRssAfter = process.memoryUsage().rss;
      const pgCpuAfter = attribution
        ? (await stack.benchmarkCgroupCounters()).postgres?.cpuUsec
        : null;
      const wal = await pool.query<{ bytes: string }>(
        "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::text AS bytes",
        [before.rows[0]!.lsn],
      );
      const args = [identity.name, identity.generationId, scope];
      const rows = (
        await pool.query(
          "SELECT entity_id,revision::text,state FROM projection_runtime.row_values WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3 ORDER BY entity_id",
          args,
        )
      ).rows;
      const journal = (
        await pool.query(
          "SELECT entity_id,revision::text,kind,state FROM projection_runtime.row_journal WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3 ORDER BY revision",
          args,
        )
      ).rows;
      const digest = createHash("sha256")
        .update(canonicalJson([rows, journal]))
        .digest("hex");
      expect(journal).toHaveLength((warmup + iterations) * profile);
      expect(await checkpoints.nextOffset("synthetic-benchmark", 0)).toBe(
        BigInt(warmup + iterations),
      );
      return {
        profile,
        repeat,
        variant,
        records: iterations,
        mutations: iterations * profile,
        elapsedMs,
        recordsPerSecond: (iterations * 1000) / elapsedMs,
        mutationsPerSecond: (iterations * profile * 1000) / elapsedMs,
        p50: percentile(samples, 0.5),
        p95: percentile(samples, 0.95),
        p99: percentile(samples, 0.99),
        mean: samples.reduce((a, b) => a + b, 0) / samples.length,
        statementCount,
        walBytes: wal.rows[0]!.bytes,
        harnessCpuMs: (cpu.user + cpu.system) / 1000,
        ...(attribution
          ? {
              postgresCpuMs:
                pgCpuBefore && pgCpuAfter
                  ? Number(BigInt(pgCpuAfter) - BigInt(pgCpuBefore)) / 1000
                  : null,
            }
          : {}),
        harnessRssBefore,
        harnessRssAfter,
        digest,
        rowCount: rows.length,
        journalCount: journal.length,
      };
    }
    for (const profile of profiles)
      for (let repeat = 0; repeat < repeats; repeat++) {
        const pair =
          repeat % 2 === 0
            ? ([
                ["baseline", baseline],
                ["candidate", updateProjectionRows],
              ] as const)
            : ([
                ["candidate", updateProjectionRows],
                ["baseline", baseline],
              ] as const);
        const first = await run(profile, repeat, pair[0][0], pair[0][1]);
        const second = await run(profile, repeat, pair[1][0], pair[1][1]);
        expect(first.digest).toBe(second.digest);
        results.push(first, second);
      }
    const output = JSON.stringify(
      { attribution, iterations, repeats, warmup, results },
      null,
      2,
    );
    if (process.env.ROW_BENCHMARK_OUTPUT)
      writeFileSync(process.env.ROW_BENCHMARK_OUTPUT, output + "\n");
    console.info(`ROW_JOURNAL_BENCHMARK ${output}`);
  }, 180_000);
});
