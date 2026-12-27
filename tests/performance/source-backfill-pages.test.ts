import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createHash } from "node:crypto";
import { writeFileSync } from "node:fs";
import type { Pool, PoolClient } from "pg";
import { z } from "zod";
import { uuidv7 } from "@event-store/contracts";
import { PostgresEventStore } from "@event-store/postgres-store";
import {
  captureSourceManifest,
  createTypedProjectionRuntime,
  defineEventDescriptor,
  onProjectionEvent,
  TypedProjectionDispatcher,
  type ProjectionIdentity,
} from "@event-store/projection-runtime";
import { EventStoreStack } from "../fixtures/event-store-stack.js";

const suite =
  process.env.RUN_SOURCE_BACKFILL_BENCHMARK === "true"
    ? describe
    : describe.skip;
const namespace = "synthetic-backfill-benchmark";
const streamCount = 32;
const recordsPerStream = 32;
const total = streamCount * recordsPerStream;
const descriptor = defineEventDescriptor(
  {
    namespace,
    aggregateType: "Stock",
    eventName: "synthetic.stock.delta",
    schemaVersion: 1,
  },
  z.strictObject({ quantity: z.int() }),
);

/** Count the actual driver query calls issued by this benchmark's runtime only.
 * PostgreSQL internals, planner operations and other sessions are not counted. */
function measuredPool(pool: Pool) {
  const counters = { statements: 0, begin: 0, commit: 0 };
  function count(args: unknown[]) {
    counters.statements++;
    if (args[0] === "BEGIN") counters.begin++;
    if (args[0] === "COMMIT") counters.commit++;
  }
  const wrapClient = (client: PoolClient) =>
    new Proxy(client, {
      get(target, key) {
        if (key === "query")
          return (...args: unknown[]) => {
            count(args);
            return Reflect.apply(target.query, target, args);
          };
        const value = Reflect.get(target, key, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
  const wrapped = new Proxy(pool, {
    get(target, key) {
      if (key === "query")
        return (...args: unknown[]) => {
          count(args);
          return Reflect.apply(target.query, target, args);
        };
      if (key === "connect")
        return async () => wrapClient(await target.connect());
      const value = Reflect.get(target, key, target);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  return { wrapped, counters };
}
function percentile95(numbers: number[]) {
  const values = [...numbers].sort((a, b) => a - b);
  return values[Math.ceil(values.length * 0.95) - 1]!;
}

suite("real PostgreSQL source backfill page size comparison", () => {
  const stack = new EventStoreStack();
  let pool: Pool;
  beforeAll(async () => {
    await stack.start();
    pool = await stack.pool();
    const store = new PostgresEventStore(pool);
    await pool.query(
      "CREATE SCHEMA source_backfill_bench; CREATE TABLE source_backfill_bench.rows(generation_id uuid,event_id uuid,stream_revision bigint,quantity int,PRIMARY KEY(generation_id,event_id)); CREATE TABLE source_backfill_bench.ready(generation_id uuid PRIMARY KEY,fold_count int,fold_sum bigint)",
    );
    for (let stream = 0; stream < streamCount; stream++) {
      const requestId = uuidv7();
      await store.append({
        producerService: "synthetic-benchmark",
        namespace,
        aggregateType: "Stock",
        aggregateId: uuidv7(),
        requestId,
        expectedRevision: { kind: "no_stream" },
        context: {
          requestId,
          correlationId: uuidv7(),
          causationId: null,
          actor: { kind: "service", subjectRef: "synthetic-benchmark" },
        },
        events: Array.from({ length: recordsPerStream }, (_, index) => ({
          eventName: descriptor.identity.eventName,
          schemaVersion: 1,
          occurredAt: "2026-08-04T10:12:18.120Z",
          payload: { quantity: ((stream * recordsPerStream + index) % 11) - 5 },
        })),
      });
    }
    expect(
      (
        await pool.query<{ total: number }>(
          "SELECT count(*)::int AS total FROM event_store.events WHERE namespace=$1",
          [namespace],
        )
      ).rows[0]?.total,
    ).toBe(total);
  }, 180_000);
  afterAll(async () => {
    await pool?.end();
    await stack.stop();
  }, 60_000);
  it("compares 1, 16, 64 and 128 records per transaction over identical committed history", async () => {
    const digest = (rows: unknown[]) =>
      createHash("sha256").update(JSON.stringify(rows)).digest("hex");
    const sourceRows = (
      await pool.query(
        "SELECT event_id::text,stream_revision::text,(event_envelope->'payload'->>'quantity')::int AS quantity FROM event_store.events WHERE namespace=$1 ORDER BY event_id",
        [namespace],
      )
    ).rows;
    const expectedDigest = digest(sourceRows);
    const measurements = [];
    for (const pageSize of [1, 16, 64, 128]) {
      const identity: ProjectionIdentity = {
        name: `source-backfill-page-${pageSize}`,
        generationId: uuidv7(),
      };
      await pool.query(
        "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'building',clock_timestamp())",
        [identity.name, identity.generationId],
      );
      const captureStarted = performance.now();
      expect(
        await captureSourceManifest(pool, identity, namespace, total),
      ).toBe(BigInt(total));
      const captureMs = performance.now() - captureStarted;
      const { wrapped, counters } = measuredPool(pool);
      const dispatcher = new TypedProjectionDispatcher([
        onProjectionEvent(descriptor, async (client, event) => {
          await client.query(
            "INSERT INTO source_backfill_bench.rows VALUES ($1,$2,$3,$4)",
            [
              identity.generationId,
              event.eventId,
              event.streamRevision,
              event.payload.quantity,
            ],
          );
        }),
      ]);
      const runtime = createTypedProjectionRuntime(
        wrapped,
        identity,
        dispatcher,
      ).createSourceBackfill(namespace, {
        pageSize,
        afterBootstrap: async (client) => {
          await client.query(
            "INSERT INTO source_backfill_bench.ready SELECT $1,count(*)::int,COALESCE(sum(quantity),0) FROM source_backfill_bench.rows WHERE generation_id=$1",
            [identity.generationId],
          );
        },
      });
      const pageCount = Math.ceil(total / pageSize);
      const durations: number[] = [];
      const cpuStart = process.cpuUsage();
      const started = performance.now();
      for (let page = 0; page < pageCount; page++) {
        const begin = performance.now();
        const progress = await runtime.runPage();
        durations.push(performance.now() - begin);
        expect(progress.processed).toBe(
          BigInt(Math.min(total, (page + 1) * pageSize)),
        );
        expect(progress.total).toBe(BigInt(total));
        expect(progress.ready).toBe(page === pageCount - 1);
      }
      const wallMs = performance.now() - started;
      const cpu = process.cpuUsage(cpuStart);
      const rows = (
        await pool.query(
          "SELECT event_id::text,stream_revision::text,quantity FROM source_backfill_bench.rows WHERE generation_id=$1 ORDER BY event_id",
          [identity.generationId],
        )
      ).rows;
      expect(digest(rows)).toBe(expectedDigest);
      const ready = (
        await pool.query<{ fold_count: number; fold_sum: string }>(
          "SELECT fold_count,fold_sum::text FROM source_backfill_bench.ready WHERE generation_id=$1",
          [identity.generationId],
        )
      ).rows;
      expect(ready).toEqual([
        {
          fold_count: total,
          fold_sum: sourceRows
            .reduce((sum, row) => sum + Number(row.quantity), 0)
            .toString(),
        },
      ]);
      expect(counters.commit).toBe(pageCount + 1);
      expect(counters.begin).toBe(counters.commit);
      measurements.push({
        pageSize,
        records: total,
        pages: pageCount,
        manifestCaptureMs: Number(captureMs.toFixed(2)),
        foldWallMs: Number(wallMs.toFixed(2)),
        recordsPerSecond: Number(((total * 1000) / wallMs).toFixed(2)),
        pageP95Ms: Number(percentile95(durations).toFixed(2)),
        driverStatements: counters.statements,
        projectionTransactions: counters.commit,
        harnessCpuMs: Number(((cpu.user + cpu.system) / 1000).toFixed(2)),
        digest: expectedDigest,
        ready: true,
      });
    }
    expect(measurements.at(-1)!.projectionTransactions).toBeLessThan(
      measurements[0]!.projectionTransactions,
    );
    expect(measurements.at(-1)!.driverStatements).toBeLessThan(
      measurements[0]!.driverStatements,
    );
    const version = (await pool.query<{ version: string }>("SELECT version()"))
      .rows[0]?.version;
    const result = JSON.stringify(
      {
        benchmark:
          "same committed synthetic source history, cold-to-warm sequential order; capture excluded from fold throughput",
        node: process.version,
        arch: process.arch,
        postgres: version,
        streamCount,
        recordsPerStream,
        measurements,
      },
      null,
      2,
    );
    if (process.env.SOURCE_BACKFILL_BENCHMARK_OUTPUT)
      writeFileSync(
        process.env.SOURCE_BACKFILL_BENCHMARK_OUTPUT,
        result + "\n",
      );
    console.log(result);
  }, 180_000);
});
