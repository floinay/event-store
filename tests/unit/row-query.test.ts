import { describe, it, expect } from "vitest";
import type { Pool } from "pg";
import {
  PostgresRowQuery,
  type RowQuery,
} from "@event-store/projection-runtime";
describe("typed current-row query compilation", () => {
  it("rejects unsupported fields/operators/types before database IO and keeps all names and values in parameters", async () => {
    const queries: Array<{ sql: string; args: unknown[] }> = [];
    const hostile = "field'); DROP TABLE rows; --";
    const fields = {
      quantity: "number",
      enabled: "boolean",
      [hostile]: "string",
    } as const;
    const fake = {
      query: async (sql: string, args: unknown[]) => {
        queries.push({ sql, args });
        return {
          rows: [
            {
              generation_id: "019fc9c9-84d4-754c-ba77-8a8a9d9c586a",
              head: "1",
              entity_id: "a",
              revision: "1",
              sort_value: "a",
              state: { [hostile]: "value' OR TRUE --" },
            },
          ],
        };
      },
    } as unknown as Pool;
    const query = new PostgresRowQuery(fake, "synthetic", fields);
    await expect(
      query.query("scope", {
        where: [{ field: "quantity", op: "eq", value: "2" }],
      } as unknown as RowQuery<typeof fields>),
    ).rejects.toThrow("typed predicate");
    await expect(
      query.query("scope", {
        where: [{ field: "enabled", op: "gt", value: true }],
      }),
    ).rejects.toThrow("typed predicate");
    await expect(
      query.query("scope", { select: ["unknown"] } as unknown as RowQuery<
        typeof fields
      >),
    ).rejects.toThrow("unknown query field");
    expect(queries).toHaveLength(0);
    const value = "value' OR TRUE --";
    expect(
      await query.query("scope", {
        where: [{ field: hostile, op: "eq", value }],
        select: [hostile],
        order: { field: hostile, direction: "asc" },
      }),
    ).toMatchObject({ type: "page", rows: [{ entityId: "a" }] });
    expect(queries[0]?.sql).not.toContain(hostile);
    expect(queries[0]?.sql).not.toContain(value);
    expect(queries[0]?.args).toContain(hostile);
    expect(queries[0]?.args).toContain(value);
    expect(queries[0]?.args).toContainEqual([hostile]);
    expect(await query.query("scope", { after: "malformed" })).toEqual({
      type: "resync",
    });
    expect(queries).toHaveLength(1);
  });
});
