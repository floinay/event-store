import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { spawn, execFileSync, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { join } from "node:path";
import { createHash } from "node:crypto";
import { writeFileSync } from "node:fs";
import { z } from "zod";
import { uuidv7 } from "@event-store/contracts";
import {
  captureSourceManifest,
  createSharedKafkaProjectionRunner,
  defineEventRoute,
  ProjectionCheckpointStore,
  ProjectionTransactionRunner,
  SourceBackfill,
  TypedProjectionDispatcher,
  updateProjectionRows,
  type ProjectionIdentity,
  type RowMutation,
} from "@event-store/projection-runtime";
import { ReplayCoordinator } from "@event-store/replay";
import { EventStoreStack } from "../fixtures/event-store-stack.js";
import { RandomPortGenerator } from "testcontainers";
import type { Pool } from "pg";

const suite =
  process.env.RUN_MATCHED_RATE_BENCHMARK === "true" ? describe : describe.skip;
const namespace = "matched-rate-bench";
const allowedRevisions = [
  "c83ac010aac4b1a4961fb42fa566b3ec5eb6dd75",
  "8519021626651532abb4d1d3f0a97b9704efa670",
];
function assertExactRevision(): string {
  const revision = process.env.BENCHMARK_REVISION;
  if (revision === undefined || !allowedRevisions.includes(revision))
    throw new Error(
      "BENCHMARK_REVISION must identify exact public baseline or candidate SHA",
    );
  // The same benchmark-only test/fixture patch may be applied to either revision.
  // Runtime and migration source/config must match the named revision.
  execFileSync(
    "git",
    [
      "diff",
      "--exit-code",
      revision,
      "--",
      "apps",
      "packages",
      "tools",
      "migrations",
      "package.json",
      "package-lock.json",
      "tsconfig.json",
      "tsconfig.base.json",
    ],
    { stdio: "pipe" },
  );
  return revision;
}
function perThousand(
  value: string | number | null | undefined,
  completed: number,
): number | null {
  return value === null || value === undefined || completed === 0
    ? null
    : (Number(value) * 1000) / completed;
}
const rate = 20,
  warmup = 80,
  repeats = 3,
  samples = 120,
  streamCount = 64,
  maxInflight = 16;
const policy = { retainedChanges: 100_000, hardLimit: 1_000_000 };
const topic = "event-store.events.v1";
interface AppendClient extends grpc.Client {
  AppendToStream(
    request: Record<string, unknown>,
    options: { deadline: Date },
    callback: (
      error: grpc.ServiceError | null,
      response?: {
        events?: {
          event_id?: string;
          stream_revision?: string;
          eventId?: string;
          streamRevision?: string;
        }[];
      },
    ) => void,
  ): grpc.ClientUnaryCall;
}
const delay = (ms: number) =>
  new Promise<void>((resolve) => setTimeout(resolve, ms));
const stats = (values: number[]) => {
  const sorted = values.toSorted((a, b) => a - b);
  return {
    samples: values.length,
    mean: values.length
      ? values.reduce((a, b) => a + b, 0) / values.length
      : null,
    p95: values.length ? sorted[Math.ceil(values.length * 0.95) - 1]! : null,
  };
};
function mutations(sequence: number): RowMutation[] {
  const stream = sequence % streamCount;
  const pass = Math.floor(sequence / streamCount);
  return Array.from({ length: 20 }, (_, row) =>
    pass > 0 && pass % 3 === 0 && row % 3 === 0
      ? { entityId: `stream-${stream}-row-${row}`, kind: "delete" }
      : {
          entityId: `stream-${stream}-row-${row}`,
          kind: "upsert",
          state: {
            quantity: sequence + row,
            payload: "x".repeat(128),
            flag: row % 2 === 0,
          },
        },
  );
}
function hostProcess(
  pid: number | undefined,
): { cpuMs: number; rssBytes: number } | null {
  if (pid === undefined) return null;
  try {
    const parts = execFileSync("ps", ["-o", "time=,rss=", "-p", String(pid)], {
      encoding: "utf8",
    })
      .trim()
      .split(/\s+/);
    const time = parts[0];
    const rss = Number(parts[1]);
    if (time === undefined || !Number.isFinite(rss)) return null;
    const [day, clock] = time.includes("-") ? time.split("-") : ["0", time];
    const fields = clock!.split(":").map(Number);
    let seconds = 0;
    for (const part of fields) seconds = seconds * 60 + part;
    seconds += Number(day) * 86400;
    return Number.isFinite(seconds)
      ? { cpuMs: seconds * 1000, rssBytes: rss * 1024 }
      : null;
  } catch {
    return null;
  }
}
function delta(before: string | null, after: string | null): string | null {
  return before !== null && after !== null && BigInt(after) >= BigInt(before)
    ? (BigInt(after) - BigInt(before)).toString()
    : null;
}

suite(
  "matched-rate synthetic gRPC CDC + live shared projection + fixed rebuild",
  () => {
    const stack = new EventStoreStack();
    let serviceProcess: ChildProcess;
    let client: AppendClient;
    let pool: Pool;
    beforeAll(async () => {
      assertExactRevision();
      await stack.start({ cdc: true });
      pool = await stack.pool();
      const address = `127.0.0.1:${await new RandomPortGenerator().generatePort()}`;
      serviceProcess = spawn(
        process.execPath,
        [join(process.cwd(), "apps/event-store-service/dist/index.js")],
        {
          env: {
            ...process.env,
            DATABASE_URL: stack.databaseUrl,
            CONNECT_URL: stack.connectUrl,
            PRODUCER_SERVICE: "synthetic-benchmark",
            CDC_WAL_BUDGET_BYTES: String(8 * 1024 ** 3),
            GRPC_LISTEN_ADDRESS: address,
            GRPC_ALLOW_INSECURE: "true",
            NODE_OPTIONS: "--max-old-space-size=6144",
          },
          stdio: "ignore",
        },
      );
      const definition = protoLoader.loadSync(
        join(process.cwd(), "packages/contracts/proto/event_store.proto"),
        { keepCase: true, longs: String, enums: String, defaults: false },
      );
      const service = (
        grpc.loadPackageDefinition(definition) as unknown as {
          eventstore: {
            v1: { EventStoreService: grpc.ServiceClientConstructor };
          };
        }
      ).eventstore.v1.EventStoreService;
      client = new service(
        address,
        grpc.credentials.createInsecure(),
      ) as AppendClient;
      await new Promise<void>((resolve, reject) =>
        client.waitForReady(Date.now() + 30_000, (error) =>
          error ? reject(error) : resolve(),
        ),
      );
      await pool.query(
        "CREATE SCHEMA matched_rate_test; CREATE TABLE matched_rate_test.applied(generation_id uuid,event_id uuid,sequence int,PRIMARY KEY(generation_id,event_id)); CREATE TABLE matched_rate_test.ready(generation_id uuid PRIMARY KEY)",
      );
    }, 180_000);
    afterAll(async () => {
      client?.close();
      if (
        serviceProcess?.exitCode === null &&
        serviceProcess.signalCode === null
      ) {
        serviceProcess.kill("SIGTERM");
        await once(serviceProcess, "exit");
      }
      await pool?.end();
      await stack.stop();
    }, 60_000);
    it("measures identical offered rate and verifies live/rebuild outcomes without claiming real application performance", async () => {
      const first = { name: "matched-a", generationId: uuidv7() };
      const second = { name: "matched-b", generationId: uuidv7() };
      const deliveryIdentity = {
        name: "matched-delivery",
        generationId: uuidv7(),
      };
      for (const identity of [first, second])
        await pool.query(
          "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'active',clock_timestamp())",
          [identity.name, identity.generationId],
        );
      const coordinator = new ReplayCoordinator(
        pool,
        stack.connectUrl,
        [stack.kafkaBroker()],
        1,
      );
      function dispatcher(identity: ProjectionIdentity) {
        return new TypedProjectionDispatcher([
          defineEventRoute(
            {
              namespace,
              aggregateType: "Stock",
              eventName: "synthetic.stock.changed",
              schemaVersion: 1,
            },
            z.strictObject({
              sequence: z.int().nonnegative(),
              data: z.string(),
            }),
            async (client, event) => {
              await updateProjectionRows(
                client,
                identity,
                "warehouse",
                async () => mutations(event.payload.sequence),
                policy,
              );
              await client.query(
                "INSERT INTO matched_rate_test.applied VALUES ($1,$2,$3)",
                [identity.generationId, event.eventId, event.payload.sequence],
              );
            },
          ),
        ]);
      }
      function target(identity: ProjectionIdentity) {
        return {
          runner: new ProjectionTransactionRunner(
            pool,
            identity,
            (event) => event,
          ),
          checkpoint: new ProjectionCheckpointStore(pool, identity),
          apply: dispatcher(identity).handler(),
        };
      }
      const liveTargets = [target(first), target(second)];
      const clusterEpoch = "isolated-matched-rate-fixture";
      const adapter = await createSharedKafkaProjectionRunner(
        pool,
        {
          brokers: [stack.kafkaBroker()],
          topic,
          groupId: `matched-shared-${uuidv7()}`,
          deliveryIdentity,
          clusterEpoch,
        },
        liveTargets,
      );
      const kafka = new KafkaJS.Kafka({
        kafkaJS: { brokers: [stack.kafkaBroker()] },
      });
      const observer = kafka.consumer({
        kafkaJS: {
          groupId: `matched-observer-${uuidv7()}`,
          fromBeginning: true,
          autoCommit: false,
          readUncommitted: false,
        },
      });
      let live: KafkaJS.Consumer | undefined;
      const raw = new Map<string, number>();
      const visible = new Map<string, number>();
      const receiptCounts = new Map<string, number>();
      let stopPolling = false;
      let pollFailure: unknown;
      let polling: Promise<void> | undefined;
      const observedIds = new Set<string>();
      const streams = Array.from({ length: streamCount }, (_, index) => ({
        id: `019b0000-0000-7000-8000-${String(index + 1).padStart(12, "0")}`,
        revision: 0n,
        busy: false,
      }));
      let nextSequence = 0;
      async function append(
        sequence: number,
      ): Promise<{ eventId: string; invoked: number; ack: number }> {
        const stream = streams[sequence % streamCount]!;
        if (stream.busy) throw new Error("stream still busy at offered slot");
        stream.busy = true;
        const request = {
          request_id: uuidv7(),
          namespace,
          aggregate_type: "Stock",
          aggregate_id: stream.id,
          expected_revision:
            stream.revision === 0n
              ? { no_stream: {} }
              : { exact_revision: stream.revision.toString() },
          context: {
            correlation_id: uuidv7(),
            actor_json: Buffer.from(
              JSON.stringify({
                kind: "service",
                subjectRef: "synthetic-benchmark",
              }),
            ),
          },
          events: [
            {
              event_name: "synthetic.stock.changed",
              schema_version: 1,
              occurred_at: new Date().toISOString(),
              payload_json: Buffer.from(
                JSON.stringify({ sequence, data: "x".repeat(128) }),
              ),
            },
          ],
        };
        try {
          const invoked = performance.now();
          const result = await new Promise<{
            eventId: string;
            invoked: number;
            ack: number;
          }>((resolve, reject) =>
            client.AppendToStream(
              request,
              { deadline: new Date(Date.now() + 10000) },
              (error, response) => {
                if (error) {
                  reject(error);
                  return;
                }
                const event = response?.events?.[0];
                const eventId = event?.event_id ?? event?.eventId;
                const revision =
                  event?.stream_revision ?? event?.streamRevision;
                if (!eventId || revision !== String(stream.revision + 1n)) {
                  reject(
                    new Error("append acknowledgement missing event/revision"),
                  );
                  return;
                }
                resolve({ eventId, invoked, ack: performance.now() });
              },
            ),
          );
          stream.revision++;
          observedIds.add(result.eventId);
          return result;
        } finally {
          stream.busy = false;
        }
      }
      async function offered(count: number) {
        const start = performance.now();
        const inFlight = new Set<Promise<void>>();
        const completed: Array<Awaited<ReturnType<typeof append>>> = [];
        const errors: string[] = [];
        let dropped = 0;
        const schedulerLateness: number[] = [];
        for (let slot = 0; slot < count; slot++) {
          const scheduled = start + (slot * 1000) / rate;
          const wait = scheduled - performance.now();
          if (wait > 0) await delay(wait);
          schedulerLateness.push(Math.max(0, performance.now() - scheduled));
          const sequence = nextSequence++;
          if (inFlight.size >= maxInflight) {
            dropped++;
            continue;
          }
          const task = append(sequence)
            .then((value) => {
              completed.push(value);
            })
            .catch((error) => {
              errors.push(
                error instanceof Error ? error.message : String(error),
              );
            })
            .finally(() => {
              inFlight.delete(task);
            });
          inFlight.add(task);
        }
        const offeredEnd = performance.now();
        await Promise.all(inFlight);
        return {
          start,
          offeredEnd,
          completed,
          dropped,
          errors,
          schedulerLateness,
        };
      }
      async function awaitVisibility(ids: string[]) {
        const start = performance.now();
        while (performance.now() - start < 30_000) {
          if (pollFailure) throw pollFailure;
          if (ids.every((id) => raw.has(id) && visible.has(id))) return;
          await delay(25);
        }
        throw new Error(
          `visibility timed out: raw ${ids.filter((id) => raw.has(id)).length}/${ids.length}; both projections ${ids.filter((id) => visible.has(id)).length}/${ids.length}`,
        );
      }
      const resources = async () => ({
        containers: await stack.benchmarkCgroupCounters(),
        service: hostProcess(serviceProcess.pid),
        harnessRss: process.memoryUsage().rss,
        wal: (
          await pool.query<{ lsn: string }>(
            "SELECT pg_current_wal_insert_lsn()::text AS lsn",
          )
        ).rows[0]!.lsn,
      });
      const results = [];
      const stateDigest = async (identity: ProjectionIdentity) => {
        const rows = (
          await pool.query(
            "SELECT entity_id,state FROM projection_runtime.row_values WHERE projection_name=$1 AND generation_id=$2 AND scope_key='warehouse' ORDER BY entity_id",
            [identity.name, identity.generationId],
          )
        ).rows;
        return createHash("sha256").update(JSON.stringify(rows)).digest("hex");
      };
      try {
        await observer.connect();
        await observer.subscribe({ topics: [topic], replace: true });
        await observer.run({
          eachMessage: async ({ message }) => {
            const timestamp = performance.now();
            const header = message.headers?.id;
            const id = (Array.isArray(header) ? header[0] : header)?.toString();
            if (id) {
              if (!raw.has(id)) raw.set(id, timestamp);
              receiptCounts.set(id, (receiptCounts.get(id) ?? 0) + 1);
            }
          },
        });
        live = await adapter.start();
        polling = (async () => {
          while (!stopPolling) {
            try {
              const rows = (
                await pool.query<{ event_id: string }>(
                  "SELECT event_id::text FROM matched_rate_test.applied WHERE generation_id=ANY($1::uuid[]) GROUP BY event_id HAVING count(*)=2",
                  [[first.generationId, second.generationId]],
                )
              ).rows;
              const at = performance.now();
              for (const row of rows)
                if (!visible.has(row.event_id)) visible.set(row.event_id, at);
            } catch (error) {
              pollFailure = error;
              return;
            }
            await delay(25);
          }
        })();
        const pre = await offered(warmup);
        expect(pre.errors).toEqual([]);
        expect(pre.dropped).toBe(0);
        expect(pre.completed).toHaveLength(warmup);
        await awaitVisibility(pre.completed.map((event) => event.eventId));
        const baseline = assertExactRevision() === allowedRevisions[0];
        for (let repeat = 0; repeat < repeats; repeat++) {
          const withRebuild = repeat === repeats - 1;
          const generation = { name: first.name, generationId: uuidv7() };
          if (withRebuild)
            await coordinator.createGeneration({
              projectionName: generation.name,
              generationId: generation.generationId,
            });
          const capture = withRebuild
            ? await captureSourceManifest(pool, generation, namespace, 10000)
            : null;
          if (withRebuild)
            expect(capture).toBe(BigInt(warmup + repeat * samples));
          const backfill = withRebuild
            ? new SourceBackfill(
                pool,
                new ProjectionTransactionRunner(
                  pool,
                  generation,
                  (event) => event,
                ),
                dispatcher(generation).namespaceHandler(namespace, "bootstrap"),
                {
                  pageSize: 16,
                  afterBootstrap: async (tx) => {
                    await tx.query(
                      "INSERT INTO matched_rate_test.ready VALUES ($1)",
                      [generation.generationId],
                    );
                  },
                },
              )
            : null;
          const before = await resources();
          const cpuStart = process.cpuUsage();
          const rebuildStarted = performance.now();
          const rebuild = (async () => {
            if (!backfill || capture === null) return null;
            try {
              const pages = Math.ceil(Number(capture) / 16);
              for (let page = 0; page < pages; page++) {
                const progress = await backfill.runPage();
                expect(progress.ready).toBe(page === pages - 1);
              }
              return {
                outcome: "ready",
                durationMs: performance.now() - rebuildStarted,
                error: null,
              };
            } catch (error) {
              // Capture immediately so a rejected rebuild cannot become unhandled
              // while the independently scheduled live workload is still running.
              return {
                outcome: "failed",
                durationMs: performance.now() - rebuildStarted,
                error: error instanceof Error ? error.message : String(error),
              };
            }
          })();
          const measured = await offered(samples);
          const rebuildResult = await rebuild;
          await awaitVisibility(
            measured.completed.map((event) => event.eventId),
          );
          const finished = performance.now();
          const harness = process.cpuUsage(cpuStart);
          const after = await resources();
          expect(measured.dropped).toBe(0);
          expect(measured.errors).toEqual([]);
          expect(measured.completed).toHaveLength(samples);
          if (withRebuild) {
            expect(rebuildResult?.outcome).toBe(baseline ? "failed" : "ready");
            if (baseline)
              expect(rebuildResult?.error).toContain(
                "source manifest ordinal or namespace mismatch",
              );
            // Incomplete baseline or stale candidate must fail closed, preserving the old active generation.
            await expect(
              coordinator.activateSourceManifest(
                {
                  projectionName: generation.name,
                  generationId: generation.generationId,
                },
                {
                  namespace,
                  liveClusterEpoch: clusterEpoch,
                  checksums: async () => {
                    throw new Error(
                      "stale proof reached checksums unexpectedly",
                    );
                  },
                },
              ),
            ).rejects.toThrow(
              baseline
                ? "namespace manifest not ready"
                : "reconciliation incomplete",
            );
            expect(
              (
                await pool.query(
                  "SELECT generation_id::text FROM projection_runtime.generations WHERE projection_name=$1 AND status='active'",
                  [first.name],
                )
              ).rows,
            ).toEqual([{ generation_id: first.generationId }]);
            const applied = await pool.query<{ count: number }>(
              "SELECT count(*)::int AS count FROM matched_rate_test.applied WHERE generation_id=$1",
              [generation.generationId],
            );
            if (baseline)
              expect(applied.rows[0]?.count).toBeLessThan(Number(capture));
            else expect(applied.rows[0]?.count).toBe(Number(capture));
            expect(
              (
                await pool.query(
                  "SELECT * FROM matched_rate_test.ready WHERE generation_id=$1",
                  [generation.generationId],
                )
              ).rowCount,
            ).toBe(baseline ? 0 : 1);
          }
          const wal = await pool.query<{ bytes: string }>(
            "SELECT pg_wal_lsn_diff($1,$2)::text AS bytes",
            [after.wal, before.wal],
          );
          const rawDelta = measured.completed.map(
            (event) => visible.get(event.eventId)! - raw.get(event.eventId)!,
          );
          const cgroups = Object.fromEntries(
            Object.entries(before.containers).map(([name, prior]) => {
              const current = after.containers[name];
              return [
                name,
                {
                  cpuUsec: delta(prior.cpuUsec, current?.cpuUsec ?? null),
                  readBytes: delta(prior.readBytes, current?.readBytes ?? null),
                  writeBytes: delta(
                    prior.writeBytes,
                    current?.writeBytes ?? null,
                  ),
                  memoryBefore: prior.memoryBytes,
                  memoryAfter: current?.memoryBytes ?? null,
                },
              ];
            }),
          );
          const serviceCpuDeltaMs =
            before.service && after.service
              ? after.service.cpuMs - before.service.cpuMs
              : null;
          const normalizedContainerCounters = Object.fromEntries(
            Object.entries(cgroups).map(([name, value]) => [
              name,
              {
                cpuMsPer1000:
                  perThousand(value.cpuUsec, measured.completed.length) === null
                    ? null
                    : perThousand(value.cpuUsec, measured.completed.length)! /
                      1000,
                readBytesPer1000: perThousand(
                  value.readBytes,
                  measured.completed.length,
                ),
                writeBytesPer1000: perThousand(
                  value.writeBytes,
                  measured.completed.length,
                ),
              },
            ]),
          );
          results.push({
            repeat,
            phase: withRebuild ? "live-rebuild-attempt" : "steady-live",
            offered: samples,
            offeredRate: rate,
            offerWallMs: measured.offeredEnd - measured.start,
            offeredActualRate:
              ((samples - 1) * 1000) / (measured.offeredEnd - measured.start),
            schedulerLateness: stats(measured.schedulerLateness),
            completed: measured.completed.length,
            dropped: measured.dropped,
            errors: measured.errors,
            goodputEventsPerSecond:
              (measured.completed.length * 1000) / (finished - measured.start),
            measurementWallMs: finished - measured.start,
            invokeToAckMs: stats(
              measured.completed.map((event) => event.ack - event.invoked),
            ),
            invokeToKafkaFirstReceiptMs: stats(
              measured.completed.map(
                (event) => raw.get(event.eventId)! - event.invoked,
              ),
            ),
            invokeToBothProjectionsVisibleMs: stats(
              measured.completed.map(
                (event) => visible.get(event.eventId)! - event.invoked,
              ),
            ),
            rawKafkaObserverToBothVisibleMs: stats(rawDelta),
            negativeObserverDeltas: rawDelta.filter((n) => n < 0).length,
            duplicateKafkaReceipts: measured.completed.reduce(
              (n, event) => n + (receiptCounts.get(event.eventId) ?? 1) - 1,
              0,
            ),
            fixedManifestCaptured: capture === null ? null : Number(capture),
            rebuild: rebuildResult,
            activationRefused: withRebuild
              ? baseline
                ? "incomplete"
                : "stale"
              : null,
            fixtureContainers: cgroups,
            normalizedPer1000CompletedLiveEvents: withRebuild
              ? null
              : {
                  containers: normalizedContainerCounters,
                  serviceCpuMs: perThousand(
                    serviceCpuDeltaMs,
                    measured.completed.length,
                  ),
                  harnessCpuMs: perThousand(
                    (harness.user + harness.system) / 1000,
                    measured.completed.length,
                  ),
                  postgresWalBytes: perThousand(
                    wal.rows[0]?.bytes,
                    measured.completed.length,
                  ),
                },
            serviceCpuDeltaMs:
              before.service && after.service
                ? after.service.cpuMs - before.service.cpuMs
                : null,
            serviceRssBefore: before.service?.rssBytes ?? null,
            serviceRssAfter: after.service?.rssBytes ?? null,
            harnessCpuMs: (harness.user + harness.system) / 1000,
            harnessRssBefore: before.harnessRss,
            harnessRssAfter: after.harnessRss,
            postgresWalBytes: wal.rows[0]?.bytes ?? null,
            firstModelDigest: await stateDigest(first),
            secondModelDigest: await stateDigest(second),
          });
          expect(results.at(-1)!.firstModelDigest).toBe(
            results.at(-1)!.secondModelDigest,
          );
        }
        expect(observedIds.size).toBe(warmup + repeats * samples);
        const failures = await pool.query(
          "SELECT * FROM projection_runtime.failures WHERE projection_name=$1",
          [deliveryIdentity.name],
        );
        expect(failures.rowCount).toBe(0);
        const json = JSON.stringify(
          {
            benchmark:
              "matched-rate synthetic public fixture; query visibility polling is bounded observation, not exact commit timestamp",
            revision: assertExactRevision(),
            node: process.version,
            arch: process.arch,
            parameters: {
              rate,
              warmup,
              repeats,
              samples,
              streamCount,
              maxInflight,
              projections: 2,
              mutationsPerProjectionEvent: 20,
              rebuildPageSize: 16,
              pollIntervalMs: 25,
            },
            results,
          },
          null,
          2,
        );
        const path = process.env.BENCHMARK_OUTPUT;
        if (path) writeFileSync(path, json + "\n", "utf8");
        console.log(json);
      } finally {
        stopPolling = true;
        await polling;
        await live?.disconnect().catch(() => undefined);
        await observer.disconnect().catch(() => undefined);
      }
    }, 240_000);
  },
);
