import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Pool } from "pg";
import { z } from "zod";
import { uuidv7 } from "@event-store/contracts";
import {
  PostgresEventStore,
  type AppendInput,
} from "@event-store/postgres-store";
import {
  captureSourceManifest,
  createTypedProjectionRuntime,
  defineEventDescriptor,
  onProjectionEvent,
  SourceBackfill,
  ProjectionTransactionRunner,
  TypedProjectionDispatcher,
  defineEventRoute,
  type ProjectionIdentity,
} from "@event-store/projection-runtime";
import { EventStoreStack } from "../fixtures/event-store-stack.js";

const suite = process.env.RUN_INTEGRATION === "true" ? describe : describe.skip;
function input(counter: number, namespace = "inventory"): AppendInput {
  const requestId = uuidv7();
  return {
    producerService: "synthetic-inventory",
    namespace,
    aggregateType: "Stock",
    aggregateId: uuidv7(),
    requestId,
    expectedRevision: { kind: "no_stream" },
    context: {
      requestId,
      correlationId: uuidv7(),
      causationId: null,
      actor: { kind: "service", subjectRef: "synthetic-inventory" },
    },
    events: [
      {
        eventName: "inventory.stock.received",
        schemaVersion: 1,
        occurredAt: "2026-08-04T10:12:18.120Z",
        payload: { quantity: counter },
      },
    ],
  };
}
suite("fixed-set committed source manifest", () => {
  const stack = new EventStoreStack();
  let pool: Pool;
  let source: PostgresEventStore;
  beforeAll(async () => {
    await stack.start();
    pool = await stack.pool();
    source = new PostgresEventStore(pool);
  }, 180_000);
  afterAll(async () => {
    await pool?.end();
    await stack.stop();
  }, 60_000);
  it("fixes visibility despite a late lower-number commit, resumes pages, and commits after-bootstrap readiness exactly once", async () => {
    const identity = { name: "source-fixed-manifest", generationId: uuidv7() };
    const laterIdentity = {
      name: "source-fixed-manifest-next",
      generationId: uuidv7(),
    };
    const limitedIdentity = {
      name: "source-fixed-manifest-limited",
      generationId: uuidv7(),
    };
    const create = async (id: ProjectionIdentity) =>
      pool.query(
        "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'building',clock_timestamp())",
        [id.name, id.generationId],
      );
    await create(identity);
    await create(laterIdentity);
    await create(limitedIdentity);
    await pool.query(
      "CREATE SCHEMA source_manifest_test; CREATE TABLE source_manifest_test.rows(generation_id uuid,event_id uuid,quantity int,PRIMARY KEY(generation_id,event_id)); CREATE TABLE source_manifest_test.ready(generation_id uuid PRIMARY KEY);",
    );
    const late = await pool.connect();
    let lateClosed = false;
    let firstNumber: string | undefined;
    try {
      await late.query("BEGIN");
      const earlier = input(1);
      const result = await late.query<{
        response: { events: { eventNumber: string }[] };
      }>(
        "SELECT event_store.append_v1($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9::jsonb) AS response",
        [
          earlier.producerService,
          earlier.namespace,
          earlier.aggregateType,
          earlier.aggregateId,
          earlier.requestId,
          earlier.expectedRevision.kind,
          null,
          JSON.stringify(earlier.events),
          JSON.stringify(earlier.context),
        ],
      );
      firstNumber = result.rows[0]?.response.events[0]?.eventNumber;
      const second = await source.append(input(2));
      const third = await source.append(input(3));
      await source.append(input(4, "elsewhere"));
      expect(BigInt(firstNumber!)).toBeLessThan(
        BigInt(second.events[0]!.eventNumber),
      );
      expect(BigInt(second.events[0]!.eventNumber)).toBeLessThan(
        BigInt(third.events[0]!.eventNumber),
      );
      await expect(
        captureSourceManifest(pool, limitedIdentity, "inventory", 1),
      ).rejects.toThrow("event limit exceeded");
      expect(
        (
          await pool.query(
            "SELECT * FROM projection_runtime.source_manifests WHERE projection_name=$1",
            [limitedIdentity.name],
          )
        ).rowCount,
      ).toBe(0);
      expect(await captureSourceManifest(pool, identity, "inventory", 10)).toBe(
        2n,
      );
      await late.query("COMMIT");
      lateClosed = true;
      expect(await captureSourceManifest(pool, identity, "inventory", 10)).toBe(
        2n,
      );
      await expect(
        captureSourceManifest(pool, identity, "elsewhere", 10),
      ).rejects.toThrow("another source namespace");
      expect(
        await captureSourceManifest(pool, laterIdentity, "inventory", 10),
      ).toBe(3n);
      const manifest = (
        await pool.query<{ event_number: string; ordinal: string }>(
          "SELECT event_envelope->>'eventNumber' AS event_number,ordinal::text FROM projection_runtime.source_manifest_events WHERE projection_name=$1 ORDER BY ordinal",
          [laterIdentity.name],
        )
      ).rows;
      expect(manifest[0]).toEqual({ event_number: firstNumber, ordinal: "0" });
    } finally {
      if (!lateClosed) await late.query("ROLLBACK").catch(() => undefined);
      late.release();
    }
    let fail = true;
    let pageFail = true;
    const dispatcher = new TypedProjectionDispatcher([
      defineEventRoute(
        {
          namespace: "inventory",
          aggregateType: "Stock",
          eventName: "inventory.stock.received",
          schemaVersion: 1,
        },
        z.strictObject({ quantity: z.int() }),
        async (client, event, context) => {
          expect(context.phase).toBe("bootstrap");
          await client.query(
            "INSERT INTO source_manifest_test.rows VALUES ($1,$2,$3)",
            [identity.generationId, event.eventId, event.payload.quantity],
          );
          if (event.payload.quantity === 2 && pageFail) {
            pageFail = false;
            throw new Error("page rollback");
          }
        },
      ),
    ]);
    function runtime() {
      return new SourceBackfill(
        pool,
        new ProjectionTransactionRunner(pool, identity, (e) => e),
        dispatcher.handler("bootstrap"),
        {
          pageSize: 1,
          afterBootstrap: async (client) => {
            await client.query(
              "INSERT INTO source_manifest_test.ready VALUES ($1)",
              [identity.generationId],
            );
            if (fail) {
              fail = false;
              throw new Error("hook rollback");
            }
          },
        },
      );
    }
    const initial = runtime();
    await expect(initial.runPage()).rejects.toThrow("page rollback");
    expect(
      (await pool.query("SELECT * FROM source_manifest_test.rows")).rowCount,
    ).toBe(0);
    expect(await runtime().runPage()).toEqual({
      processed: 1n,
      total: 2n,
      ready: false,
    });
    await expect(runtime().runPage()).rejects.toThrow("hook rollback");
    expect(
      (await pool.query("SELECT * FROM source_manifest_test.ready")).rowCount,
    ).toBe(0);
    expect(
      (
        await pool.query(
          "SELECT ready_at FROM projection_runtime.source_manifests WHERE projection_name=$1",
          [identity.name],
        )
      ).rows[0]?.ready_at,
    ).toBeNull();
    const concurrent = await Promise.all([
      runtime().runPage(),
      runtime().runPage(),
    ]);
    expect(concurrent).toEqual([
      { processed: 2n, total: 2n, ready: true },
      { processed: 2n, total: 2n, ready: true },
    ]);
    expect(await runtime().runPage()).toEqual({
      processed: 2n,
      total: 2n,
      ready: true,
    });
    expect(
      (
        await pool.query(
          "SELECT quantity FROM source_manifest_test.rows ORDER BY quantity",
        )
      ).rows,
    ).toEqual([{ quantity: 2 }, { quantity: 3 }]);
    expect(
      (await pool.query("SELECT * FROM source_manifest_test.ready")).rowCount,
    ).toBe(1);
    expect(
      (
        await pool.query(
          "SELECT status FROM projection_runtime.generations WHERE projection_name=$1",
          [identity.name],
        )
      ).rows[0]?.status,
    ).toBe("building");
  }, 30_000);
  it("pages numeric ordinals beyond nine through the reusable typed runtime", async () => {
    const identity = { name: "source-numeric-order", generationId: uuidv7() };
    const namespace = "numeric-order";
    await pool.query(
      "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'building',clock_timestamp())",
      [identity.name, identity.generationId],
    );
    await pool.query(
      "CREATE SCHEMA IF NOT EXISTS numeric_manifest_test; CREATE TABLE numeric_manifest_test.numeric_rows(sequence bigint GENERATED ALWAYS AS IDENTITY,quantity int)",
    );
    for (let index = 0; index < 24; index++)
      await source.append(input(index, namespace));
    expect(await captureSourceManifest(pool, identity, namespace, 24)).toBe(
      24n,
    );
    const descriptor = defineEventDescriptor(
      {
        namespace,
        aggregateType: "Stock",
        eventName: "inventory.stock.received",
        schemaVersion: 1,
      },
      z.strictObject({ quantity: z.int() }),
    );
    const dispatcher = new TypedProjectionDispatcher([
      onProjectionEvent(descriptor, async (client, event, context) => {
        expect(context.phase).toBe("bootstrap");
        await client.query(
          "INSERT INTO numeric_manifest_test.numeric_rows(quantity) VALUES ($1)",
          [event.payload.quantity],
        );
      }),
    ]);
    const makeRuntime = () =>
      createTypedProjectionRuntime(
        pool,
        identity,
        dispatcher,
      ).createSourceBackfill(namespace, { pageSize: 7 });
    for (const processed of [7n, 14n, 21n, 24n])
      expect(await makeRuntime().runPage()).toEqual({
        processed,
        total: 24n,
        ready: processed === 24n,
      });
    expect(
      (
        await pool.query(
          "SELECT quantity FROM numeric_manifest_test.numeric_rows ORDER BY sequence",
        )
      ).rows,
    ).toEqual(Array.from({ length: 24 }, (_, quantity) => ({ quantity })));
  }, 30_000);
});
