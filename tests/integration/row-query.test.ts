import { beforeAll, afterAll, describe, it, expect } from "vitest";
import { uuidv7 } from "@event-store/contracts";
import {
  PostgresRowQuery,
  PostgresRowCollection,
  updateProjectionRows,
  pruneProjectionRowJournal,
  type RowMutation,
  type RowQuery,
} from "@event-store/projection-runtime";
import type { Pool } from "pg";
import { EventStoreStack } from "../fixtures/event-store-stack.js";
const suite = process.env.RUN_INTEGRATION === "true" ? describe : describe.skip;
suite("typed active row queries and retention maintenance", () => {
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
  it("orders numerically, validates predicates and scope, fences paging across mutations and releases snapshot retention", async () => {
    const identity = { name: "generic-query", generationId: uuidv7() };
    await pool.query(
      "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'active',clock_timestamp())",
      [identity.name, identity.generationId],
    );
    const policy = { retainedChanges: 1, hardLimit: 100 };
    const transaction = async <T>(
      work: (client: Awaited<ReturnType<Pool["connect"]>>) => Promise<T>,
    ) => {
      const client = await pool.connect();
      try {
        await client.query("BEGIN");
        const result = await work(client);
        await client.query("COMMIT");
        return result;
      } catch (error) {
        await client.query("ROLLBACK");
        throw error;
      } finally {
        client.release();
      }
    };
    const mutate = (scope: string, changes: RowMutation[]) =>
      transaction((client) =>
        updateProjectionRows(
          client,
          identity,
          scope,
          async () => changes,
          policy,
        ),
      );
    const up = (
      entityId: string,
      quantity: number,
      label: string,
      enabled: boolean,
    ): RowMutation => ({
      entityId,
      kind: "upsert",
      state: { quantity, label, enabled, notSelected: "synthetic" },
    });
    await mutate("public-scope", [
      up("a", 10, "z", true),
      up("b", 2, "b", true),
      up("c", 2, "c", true),
      up("d", 100, "a", false),
    ]);
    await mutate("different", [up("foreign", 1, "x", true)]);
    const fields = {
      quantity: "number",
      label: "string",
      enabled: "boolean",
    } as const;
    const query = new PostgresRowQuery(pool, identity.name, fields);
    const request = {
      where: [{ field: "enabled", op: "eq", value: true }],
      order: { field: "quantity", direction: "asc" },
      select: ["label", "quantity"],
      limit: 2,
    } as const;
    const first = await query.query("public-scope", request);
    expect(first).toMatchObject({
      type: "page",
      revision: "4",
      rows: [
        { entityId: "b", state: { label: "b", quantity: 2 } },
        { entityId: "c", state: { label: "c", quantity: 2 } },
      ],
    });
    if (first.type !== "page" || !first.nextAfter)
      throw new Error("expected cursor");
    expect(
      await query.query("public-scope", { ...request, after: first.nextAfter }),
    ).toMatchObject({
      type: "page",
      rows: [{ entityId: "a", state: { label: "z", quantity: 10 } }],
    });
    expect(
      await query.query("different", { ...request, after: first.nextAfter }),
    ).toEqual({ type: "resync" });
    expect(
      await query.query("public-scope", {
        ...request,
        limit: 1,
        after: first.nextAfter,
      }),
    ).toEqual({ type: "resync" });
    const descending = await query.query("public-scope", {
      order: { field: "label", direction: "desc" },
      limit: 4,
      where: [{ field: "quantity", op: "gte", value: 10 }],
    });
    expect(descending).toMatchObject({
      type: "page",
      rows: [{ entityId: "a" }, { entityId: "d" }],
    });
    await expect(
      query.query("public-scope", {
        where: [{ field: "quantity", op: "eq", value: "2" }],
      } as unknown as RowQuery<typeof fields>),
    ).rejects.toThrow("typed predicate");
    await expect(
      query.query("public-scope", {
        select: ["notSelected"],
      } as unknown as RowQuery<typeof fields>),
    ).rejects.toThrow("unknown query field");
    const collection = new PostgresRowCollection(pool, identity.name);
    const snapshot = await collection.createSnapshot("public-scope");
    expect(snapshot).toMatchObject({ revision: "4" });
    await mutate("public-scope", [
      up("e", 3, "q", true),
      up("f", 4, "j", true),
    ]);
    expect(
      await query.query("public-scope", { ...request, after: first.nextAfter }),
    ).toEqual({ type: "resync" });
    expect(
      (await collection.readAfter("public-scope", snapshot!.cursor, 10)).type,
    ).toBe("changes");
    expect(
      await collection.releaseSnapshot("different", snapshot!.snapshotId),
    ).toBe(false);
    expect(
      await collection.releaseSnapshot("public-scope", snapshot!.snapshotId),
    ).toBe(true);
    expect(
      await transaction((client) =>
        pruneProjectionRowJournal(client, identity, "public-scope", policy),
      ),
    ).toEqual({ revision: "6", floor: "5" });
    expect(
      await collection.readAfter("public-scope", snapshot!.cursor, 10),
    ).toEqual({ type: "resync" });
  }, 30_000);
});
