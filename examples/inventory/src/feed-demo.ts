import { createHash, randomBytes } from "node:crypto";
import { createServer } from "node:http";
import { createInterface } from "node:readline/promises";
import { Pool } from "pg";
import { canonicalJson, partitionKey, uuidv7 } from "@event-store/contracts";
import {
  createSnapshotFeedHandler,
  PostgresSnapshotFeed,
  ProjectionCheckpointStore,
  ProjectionTransactionRunner,
  updateProjectionSnapshot,
} from "@event-store/projection-runtime";
import { inventoryFixture } from "./fixture.js";

// Deliberately require an isolated local demo database and never bind externally.
const databaseUrl = process.env.DATABASE_URL;
if (!databaseUrl)
  throw new Error(
    "DATABASE_URL is required for disposable event_store_feed_demo database",
  );
const database = new URL(databaseUrl);
if (
  !["localhost", "127.0.0.1", "[::1]"].includes(database.hostname) ||
  database.pathname !== "/event_store_feed_demo"
)
  throw new Error(
    "Use only a local disposable database named event_store_feed_demo",
  );
const pool = new Pool({ connectionString: databaseUrl });
const generationId = uuidv7();
const identity = { name: `inventory-feed-demo-${generationId}`, generationId };
const scope = "warehouse-a";
const token = randomBytes(18).toString("hex");
const server = createServer();
const terminal = createInterface({
  input: process.stdin,
  output: process.stdout,
});
try {
  await pool.query(
    "CREATE SCHEMA IF NOT EXISTS inventory_feed_demo; CREATE TABLE IF NOT EXISTS inventory_feed_demo.stock(generation_id uuid,item_id uuid,on_hand bigint NOT NULL,reserved bigint NOT NULL,PRIMARY KEY(generation_id,item_id))",
  );
  await pool.query(
    "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'active',clock_timestamp())",
    [identity.name, generationId],
  );
  const checkpoint = new ProjectionCheckpointStore(pool, identity);
  await checkpoint.ensureAtLowWatermark("synthetic-inventory", 0, 0n);
  const runner = new ProjectionTransactionRunner(pool, identity, (e) => e);
  const feed = new PostgresSnapshotFeed(pool, identity.name);
  const handler = createSnapshotFeedHandler(feed, {
    authorize: async (req, requested) =>
      requested === scope && req.headers.authorization === `Bearer ${token}`,
  });
  server.on("request", (req, res) => void handler(req, res));
  const events = inventoryFixture();
  for (const [index, event] of events.entries()) {
    if (index !== 0)
      await terminal.question(
        "Press Enter to deliver the next synthetic event...",
      );
    const value = canonicalJson(event);
    await runner.process(
      {
        topic: "synthetic-inventory",
        offset: BigInt(index),
        partition: 0,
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
      },
      async (client) => {
        await updateProjectionSnapshot(
          client,
          identity,
          scope,
          async (tx) => {
            const payload = event.payload as {
              quantity?: string;
              units?: string;
            };
            const amount = payload.quantity ?? payload.units;
            await tx.query(
              "INSERT INTO inventory_feed_demo.stock(generation_id,item_id,on_hand,reserved) VALUES ($1,$2,$3,$4) ON CONFLICT(generation_id,item_id) DO UPDATE SET on_hand=stock.on_hand+EXCLUDED.on_hand,reserved=stock.reserved+EXCLUDED.reserved",
              [
                generationId,
                event.aggregateId,
                event.eventName.endsWith("received") ? amount : 0,
                event.eventName.endsWith("reserved") ? amount : 0,
              ],
            );
            return (
              await tx.query(
                "SELECT item_id::text,on_hand::text,reserved::text,(on_hand-reserved)::text AS available FROM inventory_feed_demo.stock WHERE generation_id=$1 ORDER BY item_id",
                [generationId],
              )
            ).rows;
          },
          3,
        );
      },
      { requireActiveGeneration: true },
    );
    if (index === 0) {
      await new Promise<void>((resolve) =>
        server.listen(0, "127.0.0.1", resolve),
      );
      const address = server.address();
      if (!address || typeof address === "string")
        throw new Error("server address unavailable");
      const base = `http://127.0.0.1:${address.port}`;
      console.log(
        `Snapshot: curl -H 'Authorization: Bearer ${token}' '${base}/snapshot?scope=${scope}'`,
      );
      console.log(
        `Stream: curl -N -H 'Authorization: Bearer ${token}' '${base}/stream?scope=${scope}&cursor=<snapshot cursor>'`,
      );
    }
    console.log(JSON.stringify(await feed.snapshot(scope)));
  }
  await terminal.question("Press Enter to stop the demo server...");
} finally {
  terminal.close();
  server.closeAllConnections();
  await new Promise<void>((resolve) => server.close(() => resolve()));
  await pool.end();
}
