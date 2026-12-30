import type { Pool } from "pg";
import { ProjectionCheckpointStore } from "@event-store/projection-runtime";
import { uuidv7 } from "@event-store/contracts";

/** Synthetic JS/round-trip-count benchmark only: no database, broker or network.
 * Both paths resolve the same durable-position dataset on every poll. */
async function measure(members: number, polls: number) {
  let queries = 0;
  const positions = new Map<string, bigint>();
  const pool = {
    async query(sql: string, values: unknown[]) {
      queries++;
      if (sql.includes("unnest")) {
        const names = values[0] as string[];
        const offsets = names
          .map((name) => positions.get(name))
          .filter((offset): offset is bigint => offset !== undefined);
        return {
          rows: [
            {
              present: offsets.length,
              minimum: offsets.length
                ? offsets.reduce((a, b) => (a < b ? a : b)).toString()
                : null,
            },
          ],
        };
      }
      const value = positions.get(values[0] as string);
      return {
        rows: value === undefined ? [] : [{ next_offset: value.toString() }],
      };
    },
  } as unknown as Pool;
  const stores = Array.from({ length: members }, (_, i) => {
    const name = `projection-${i}`;
    positions.set(name, BigInt(1000 + i));
    return new ProjectionCheckpointStore(pool, {
      name,
      generationId: uuidv7(),
    });
  });
  const old = async () => {
    const offsets = await Promise.all(
      stores.map((store) => store.nextOffset("events", 0)),
    );
    if (offsets.some((offset) => offset === undefined)) return undefined;
    return (offsets as bigint[]).reduce((a, b) => (a < b ? a : b));
  };
  const optimized = () =>
    ProjectionCheckpointStore.minimumNextOffset(stores, "events", 0);
  const run = async (read: () => Promise<bigint | undefined>) => {
    for (let i = 0; i < 100; i++) await read();
    queries = 0;
    const start = performance.now();
    for (let i = 0; i < polls; i++)
      if ((await read()) !== 1000n) throw new Error("incorrect minimum");
    return {
      queries,
      milliseconds: Number((performance.now() - start).toFixed(3)),
    };
  };
  const individual = await run(old);
  const batched = await run(optimized);
  if (individual.queries !== members * polls || batched.queries !== polls)
    throw new Error("unexpected query count");
  positions.delete("projection-0");
  if ((await old()) !== undefined || (await optimized()) !== undefined)
    throw new Error("missing member was ignored");
  return {
    members,
    polls,
    individual,
    batched,
    queryReduction: individual.queries / batched.queries,
  };
}
console.log(
  JSON.stringify(
    {
      description:
        "in-memory synthetic checkpoint query count; elapsed time is JS only, not database performance",
      node: process.version,
      results: [
        await measure(16, 1000),
        await measure(64, 1000),
        await measure(256, 1000),
      ],
    },
    null,
    2,
  ),
);
