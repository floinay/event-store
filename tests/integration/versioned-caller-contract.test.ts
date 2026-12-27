import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { once } from "node:events";
import type { Pool } from "pg";
import type { KafkaJS } from "@confluentinc/kafka-javascript";
import { z } from "zod";
import {
  createVersionedAggregate,
  type PreparedVersioningCommand,
} from "@event-store/aggregate-sdk";
import { canonicalJson, uuidv7 } from "@event-store/contracts";
import { PostgresEventStore } from "@event-store/postgres-store";
import {
  captureSourceManifest,
  createSharedKafkaProjectionRunner,
  createTypedProjectionRuntime,
  defineEventDescriptor,
  onProjectionEvents,
  TypedProjectionDispatcher,
  PostgresRowCollection,
  createRowCollectionHandler,
  updateProjectionRows,
  type ProjectionIdentity,
} from "@event-store/projection-runtime";
import { ReplayCoordinator } from "@event-store/replay";
import { EventStoreStack } from "../fixtures/event-store-stack.js";

const suite = process.env.RUN_INTEGRATION === "true" ? describe : describe.skip;
const content = z.strictObject({
  title: z.string(),
  count: z.int().nonnegative(),
});
const namespace = "caller-contract";
const scope = "published";
const clusterEpoch = "isolated-caller-contract-epoch";
const timestamp = "2026-08-04T10:12:18.120Z";
const identity = { namespace, aggregateType: "Document", schemaVersion: 1 };
const opened = defineEventDescriptor(
  { ...identity, eventName: "versioning.draft.opened" },
  z.strictObject({
    draftId: z.int().positive(),
    baseVersion: z.int().positive().nullable(),
    content,
  }),
);
const saved = defineEventDescriptor(
  { ...identity, eventName: "versioning.draft.saved" },
  z.strictObject({
    draftId: z.int().positive(),
    draftRevision: z.int().positive(),
    content,
  }),
);
const published = defineEventDescriptor(
  { ...identity, eventName: "versioning.draft.published" },
  z.strictObject({
    draftId: z.int().positive(),
    draftRevision: z.int().nonnegative(),
    publishedVersion: z.int().positive(),
  }),
);
const hash = (value: unknown) =>
  createHash("sha256").update(canonicalJson(value)).digest("hex");
async function waitFor(check: () => Promise<boolean>) {
  const deadline = Date.now() + 60000;
  while (Date.now() < deadline) {
    if (await check()) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error("versioned caller projection catch-up timed out");
}

type Frame = {
  subscriptionId: string;
  cursor: string;
  changes: Array<{
    entityId: string;
    state: unknown;
    revision: string;
    kind: string;
  }>;
};
async function nextChanges(response: Response): Promise<Frame> {
  expect(response.status).toBe(200);
  const reader = response.body!.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  try {
    while (true) {
      const chunk = await reader.read();
      if (chunk.done) throw new Error("SSE closed before changes");
      buffer += decoder.decode(chunk.value, { stream: true });
      const frames = buffer.split("\n\n");
      buffer = frames.pop()!;
      for (const frame of frames) {
        if (frame.startsWith("event: changes"))
          return JSON.parse(frame.split("\ndata: ")[1]!);
      }
    }
  } finally {
    reader.releaseLock();
  }
}

suite(
  "representative versioned aggregate caller to rebuilt durable read feed",
  () => {
    const stack = new EventStoreStack();
    let pool: Pool;
    beforeAll(async () => {
      await stack.start({ cdc: true });
      pool = await stack.pool();
    }, 180000);
    afterAll(async () => {
      await pool?.end();
      await stack.stop();
    }, 60000);
    it("opens, saves and publishes with conflict and duplicate protection, rebuilds via the typed runtime, then reconnects the real row SSE after missed publication", async () => {
      const store = new PostgresEventStore(pool);
      const stream = {
        namespace,
        aggregateType: "Document",
        aggregateId: uuidv7(),
      };
      const aggregate = createVersionedAggregate(stream, (value) =>
        content.parse(value),
      );
      const read = async () =>
        aggregate.load(
          await store.readStream(
            stream.namespace,
            stream.aggregateType,
            stream.aggregateId,
          ),
        );
      const append = (
        plan: PreparedVersioningCommand,
        requestId = uuidv7(),
      ) => {
        if (plan.kind !== "append") throw new Error("expected append");
        return store.append({
          ...plan.stream,
          expectedRevision: plan.expectedRevision,
          events: plan.events,
          requestId,
          producerService: "catalog-command",
          context: {
            requestId,
            correlationId: requestId,
            causationId: null,
            actor: { kind: "service", subjectRef: "synthetic-editor" },
          },
        });
      };
      const create = aggregate.prepare(
        await read(),
        {
          type: "open-draft",
          source: { kind: "initial", content: { title: "first", count: 0 } },
        },
        timestamp,
      );
      const duplicateOpen = uuidv7();
      expect(await append(create, duplicateOpen)).toEqual(
        await append(create, duplicateOpen),
      );
      const initial = await read();
      const edit = aggregate.beginEdit(initial.state);
      const winner = aggregate.prepare(
        initial,
        {
          type: "save-draft",
          token: edit.token,
          content: { title: "first", count: 1 },
        },
        timestamp,
      );
      const stale = aggregate.prepare(
        initial,
        {
          type: "save-draft",
          token: edit.token,
          content: { title: "stale", count: 99 },
        },
        timestamp,
      );
      await append(winner);
      await expect(append(stale)).rejects.toMatchObject({ code: "40001" });
      const publish = async () => {
        const draft = await read();
        const plan = aggregate.prepare(
          draft,
          {
            type: "publish-draft",
            token: aggregate.beginEdit(draft.state).token,
          },
          timestamp,
        );
        const requestId = uuidv7();
        expect(await append(plan, requestId)).toEqual(
          await append(plan, requestId),
        );
      };
      await publish();
      expect((await read()).revision).toBe(3n);

      const old: ProjectionIdentity = {
        name: "caller-published",
        generationId: uuidv7(),
      };
      const rebuilt: ProjectionIdentity = {
        name: old.name,
        generationId: uuidv7(),
      };
      await pool.query(
        "CREATE SCHEMA caller_contract; CREATE TABLE caller_contract.drafts(generation_id uuid,entity_id uuid,content jsonb,PRIMARY KEY(generation_id,entity_id))",
      );
      await pool.query(
        "INSERT INTO projection_runtime.generations(projection_name,generation_id,status,created_at) VALUES ($1,$2,'active',clock_timestamp())",
        [old.name, old.generationId],
      );
      const coordinator = new ReplayCoordinator(
        pool,
        stack.connectUrl,
        [stack.kafkaBroker()],
        1,
      );
      await coordinator.createGeneration({
        projectionName: rebuilt.name,
        generationId: rebuilt.generationId,
      });
      const dispatcher = new TypedProjectionDispatcher([
        onProjectionEvents(
          [opened, saved, published],
          async (client, event) => {
            if (event.eventName === "versioning.draft.published") {
              const row = (
                await client.query<{ content: z.infer<typeof content> }>(
                  "DELETE FROM caller_contract.drafts WHERE generation_id=$1 AND entity_id=$2 RETURNING content",
                  [rebuilt.generationId, event.aggregateId],
                )
              ).rows[0];
              if (!row) throw new Error("published draft missing");
              await updateProjectionRows(client, rebuilt, scope, async () => [
                {
                  kind: "upsert",
                  entityId: event.aggregateId,
                  state: {
                    version: event.payload.publishedVersion,
                    ...row.content,
                  },
                },
              ]);
            } else {
              await client.query(
                "INSERT INTO caller_contract.drafts VALUES ($1,$2,$3) ON CONFLICT(generation_id,entity_id) DO UPDATE SET content=EXCLUDED.content",
                [
                  rebuilt.generationId,
                  event.aggregateId,
                  event.payload.content,
                ],
              );
            }
          },
        ),
      ]);
      const runtime = createTypedProjectionRuntime(pool, rebuilt, dispatcher);
      const collection = new PostgresRowCollection(pool, old.name);
      expect(await captureSourceManifest(pool, rebuilt, namespace)).toBe(3n);
      expect(
        await runtime
          .createSourceBackfill(namespace, { pageSize: 2 })
          .runPage(),
      ).toMatchObject({ processed: 2n, ready: false });
      expect(
        await runtime
          .createSourceBackfill(namespace, { pageSize: 2 })
          .runPage(),
      ).toMatchObject({ processed: 3n, ready: true });
      expect((await collection.createSnapshot(scope))?.rows).toEqual([]);
      const expectedState = async () => {
        const history = (await read()).state.history;
        const last = history.at(-1)!;
        return [
          {
            entity_id: stream.aggregateId,
            state: { version: last.version, ...last.content },
          },
        ];
      };
      const actualState = async () =>
        (
          await pool.query(
            "SELECT entity_id,state FROM projection_runtime.row_values WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3 ORDER BY entity_id",
            [rebuilt.name, rebuilt.generationId, scope],
          )
        ).rows;
      await coordinator.activateSourceManifest(
        { projectionName: rebuilt.name, generationId: rebuilt.generationId },
        {
          namespace,
          liveClusterEpoch: clusterEpoch,
          checksums: async () => ({
            expected: hash(await expectedState()),
            actual: hash(await actualState()),
          }),
        },
      );
      const handler = createRowCollectionHandler(collection, {
        authorize: async (req, key) =>
          req.headers.authorization === "Bearer caller-contract" &&
          key === scope,
        pollMs: 50,
        pageSize: 10,
      });
      const server = createServer((req, res) => void handler(req, res));
      server.listen(0, "127.0.0.1");
      await once(server, "listening");
      const address = server.address();
      if (!address || typeof address === "string")
        throw new Error("server address");
      const base = `http://127.0.0.1:${address.port}`;
      const post = (
        path: string,
        body: unknown,
        signal = AbortSignal.timeout(15000),
      ) =>
        fetch(base + path, {
          method: "POST",
          headers: {
            authorization: "Bearer caller-contract",
            "content-type": "application/json",
          },
          body: JSON.stringify(body),
          signal,
        });
      let consumer: KafkaJS.Consumer | undefined,
        abort = new AbortController();
      try {
        const adapter = await createSharedKafkaProjectionRunner(
          pool,
          {
            brokers: [stack.kafkaBroker()],
            groupId: `caller-live-${uuidv7()}`,
            topic: "event-store.events.v1",
            clusterEpoch,
            deliveryIdentity: {
              name: "caller-delivery",
              generationId: uuidv7(),
            },
          },
          [runtime.target],
        );
        consumer = await adapter.start();
        const snapshot = (await (
          await post("/row-snapshots", { scope })
        ).json()) as { cursor: string; rows: unknown[] };
        expect(snapshot.rows).toMatchObject([
          {
            entityId: stream.aggregateId,
            state: { version: 1, title: "first", count: 1 },
          },
        ]);
        const nextVersion = async (version: number) => {
          const loaded = await read();
          await append(
            aggregate.prepare(
              loaded,
              {
                type: "open-draft",
                source: { kind: "published", version: version - 1 },
              },
              timestamp,
            ),
          );
          const draft = await read();
          await append(
            aggregate.prepare(
              draft,
              {
                type: "save-draft",
                token: aggregate.beginEdit(draft.state).token,
                content: { title: `version-${version}`, count: version },
              },
              timestamp,
            ),
          );
          await publish();
        };
        const subscribe = (cursor: string) =>
          post(
            "/row-stream",
            { subscriptions: [{ id: "publications", scope, cursor }] },
            AbortSignal.any([abort.signal, AbortSignal.timeout(30000)]),
          );
        const live = await subscribe(snapshot.cursor);
        await nextVersion(2);
        const second = await nextChanges(live);
        expect(second).toMatchObject({
          subscriptionId: "publications",
          changes: [
            {
              entityId: stream.aggregateId,
              state: { version: 2, title: "version-2", count: 2 },
              revision: "2",
            },
          ],
        });
        abort.abort();
        abort = new AbortController();
        await nextVersion(3);
        await waitFor(
          async () => hash(await actualState()) === hash(await expectedState()),
        );
        const resumed = await subscribe(second.cursor);
        const third = await nextChanges(resumed);
        expect(third).toMatchObject({
          subscriptionId: "publications",
          changes: [
            {
              entityId: stream.aggregateId,
              state: { version: 3, title: "version-3", count: 3 },
              revision: "3",
            },
          ],
        });
        expect((await read()).revision).toBe(9n);
        const final = (await (
          await post("/row-snapshots", { scope })
        ).json()) as { cursor: string; rows: unknown[] };
        expect(final.cursor).toBe(third.cursor);
        expect(final.rows).toMatchObject([
          {
            entityId: stream.aggregateId,
            state: { version: 3, title: "version-3", count: 3 },
          },
        ]);
        expect(await collection.readAfter(scope, third.cursor, 10)).toEqual({
          type: "changes",
          changes: [],
        });
      } finally {
        abort.abort();
        await consumer?.disconnect().catch(() => undefined);
        server.closeAllConnections();
        await new Promise<void>((resolve) => server.close(() => resolve()));
      }
    }, 120000);
  },
);
