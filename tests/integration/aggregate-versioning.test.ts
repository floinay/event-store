import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  createVersionedAggregate,
  type PreparedVersioningCommand,
} from "@event-store/aggregate-sdk";
import { uuidv7 } from "@event-store/contracts";
import { PostgresEventStore } from "@event-store/postgres-store";
import { EventStoreStack } from "../fixtures/event-store-stack.js";
import { z } from "zod";
import type { Pool } from "pg";

const suite = process.env.RUN_INTEGRATION === "true" ? describe : describe.skip;
const contentSchema = z.strictObject({
  title: z.string(),
  count: z.int().nonnegative(),
});
const timestamp = "2026-08-04T10:12:18.120Z";

suite("versioned aggregate with durable optimistic stream revisions", () => {
  const stack = new EventStoreStack();
  let pool: Pool;
  let store: PostgresEventStore;
  beforeAll(async () => {
    await stack.start();
    pool = await stack.pool();
    store = new PostgresEventStore(pool);
  }, 180_000);
  afterAll(async () => {
    await pool?.end();
    await stack.stop();
  }, 60_000);

  it("persists explicit saves, rejects a concurrent stale plan, deduplicates append retries and reconstructs published history", async () => {
    const stream = {
      namespace: "catalog",
      aggregateType: "Document",
      aggregateId: uuidv7(),
    };
    const aggregate = createVersionedAggregate(stream, (value) =>
      contentSchema.parse(value),
    );
    const read = async () =>
      aggregate.load(
        await store.readStream(
          stream.namespace,
          stream.aggregateType,
          stream.aggregateId,
        ),
      );
    const submit = (plan: PreparedVersioningCommand, requestId = uuidv7()) => {
      if (plan.kind !== "append")
        throw new Error("test expected an append plan");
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
          actor: { kind: "user", subjectRef: "catalog-editor" },
        },
      });
    };
    const opened = aggregate.prepare(
      await read(),
      {
        type: "open-draft",
        source: { kind: "initial", content: { title: "initial", count: 0 } },
      },
      timestamp,
    );
    const requestId = uuidv7();
    expect(await submit(opened, requestId)).toEqual(
      await submit(opened, requestId),
    );
    const loaded = await read();
    expect(loaded.revision).toBe(1n);
    const left = aggregate.beginEdit(loaded.state);
    const right = aggregate.beginEdit(loaded.state);
    left.content.count = 1;
    right.content.count = 2;
    const leftPlan = aggregate.prepare(
      loaded,
      { type: "save-draft", token: left.token, content: left.content },
      timestamp,
    );
    const rightPlan = aggregate.prepare(
      loaded,
      { type: "save-draft", token: right.token, content: right.content },
      timestamp,
    );
    expect(await read()).toEqual(loaded); // local edit has not written anything
    const results = await Promise.allSettled([
      submit(leftPlan),
      submit(rightPlan),
    ]);
    expect(
      results.filter((result) => result.status === "fulfilled"),
    ).toHaveLength(1);
    const rejected = results.find((result) => result.status === "rejected");
    expect(rejected).toMatchObject({ reason: { code: "40001" } });
    const winner = await read();
    const count = winner.state.draft?.content.count;
    expect(count).toBe(results[0]?.status === "fulfilled" ? 1 : 2);
    expect(winner.revision).toBe(2n);
    expect(() =>
      aggregate.prepare(
        winner,
        { type: "save-draft", token: left.token, content: left.content },
        timestamp,
      ),
    ).toThrow("draft no longer exists or its saved revision changed");
    const unsaved = aggregate.beginEdit(winner.state);
    unsaved.content.count = 100;
    await submit(
      aggregate.prepare(
        winner,
        { type: "publish-draft", token: unsaved.token },
        timestamp,
      ),
    );
    const first = await read();
    expect(first.state.history).toEqual([
      { version: 1, baseVersion: null, content: { title: "initial", count } },
    ]);
    await submit(
      aggregate.prepare(
        first,
        { type: "open-draft", source: { kind: "published", version: 1 } },
        timestamp,
      ),
    );
    const working = await read();
    const edit = aggregate.beginEdit(working.state);
    edit.content.title = "updated";
    await submit(
      aggregate.prepare(
        working,
        { type: "save-draft", token: edit.token, content: edit.content },
        timestamp,
      ),
    );
    const saved = await read();
    const publish = aggregate.prepare(
      saved,
      { type: "publish-draft", token: aggregate.beginEdit(saved.state).token },
      timestamp,
    );
    const publishRequest = uuidv7();
    expect(await submit(publish, publishRequest)).toEqual(
      await submit(publish, publishRequest),
    );
    const final = await read();
    expect(final.revision).toBe(6n);
    expect(final.state.history).toEqual([
      { version: 1, baseVersion: null, content: { title: "initial", count } },
      { version: 2, baseVersion: 1, content: { title: "updated", count } },
    ]);
    expect(final.state.draft).toBeNull();
    expect(first.state.history).toHaveLength(1);
    await submit(
      aggregate.prepare(
        final,
        { type: "open-draft", source: { kind: "published", version: 2 } },
        timestamp,
      ),
    );
    const unchanged = await read();
    const noChange = aggregate.beginEdit(unchanged.state);
    expect(
      aggregate.prepare(
        unchanged,
        {
          type: "save-draft",
          token: noChange.token,
          content: noChange.content,
        },
        timestamp,
      ),
    ).toEqual({ kind: "noop", observedRevision: 7n });
    expect(
      aggregate.prepare(
        unchanged,
        { type: "publish-draft", token: noChange.token },
        timestamp,
      ),
    ).toEqual({ kind: "noop", observedRevision: 7n });
    expect(
      await store.getStreamHead(
        stream.namespace,
        stream.aggregateType,
        stream.aggregateId,
      ),
    ).toBe(7n);
    await submit(
      aggregate.prepare(
        unchanged,
        { type: "discard-draft", token: noChange.token },
        timestamp,
      ),
    );
    expect((await read()).state.history).toEqual(final.state.history);
    expect((await read()).state.draft).toBeNull();
    expect(
      await store.getStreamHead(
        stream.namespace,
        stream.aggregateType,
        stream.aggregateId,
      ),
    ).toBe(8n);
  });
});
