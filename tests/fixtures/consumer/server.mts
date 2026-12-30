import { strict as assert } from "node:assert";
import type { Pool, PoolClient } from "pg";
import { z } from "zod";
import { createVersionedAggregate } from "@event-store/aggregate-sdk";
import { StoredEventSchema, uuidv7 } from "@event-store/contracts";
import {
  parseKafkaEnvelope,
  toKafkaEnvelopeRecord,
} from "@event-store/kafka-envelope";
import { PostgresEventStore } from "@event-store/postgres-store";
import {
  createTypedProjectionRuntime,
  defineEventDescriptor,
  KafkaProjectionRunner,
  onProjectionEvents,
  TypedProjectionDispatcher,
} from "@event-store/projection-runtime";
import { UpcasterRegistry } from "@event-store/upcasting";

const stream = {
  namespace: "catalog",
  aggregateType: "Document",
  aggregateId: uuidv7(),
};
const aggregate = createVersionedAggregate(stream, (raw: unknown) =>
  z.strictObject({ title: z.string() }).parse(raw),
);
const time = "2026-01-01T00:00:00.000Z";
const first = aggregate.prepare(
  aggregate.load([]),
  {
    type: "open-draft",
    source: {
      kind: "initial",
      content: { title: "Synthetic document" },
    },
  },
  time,
);
assert.equal(first.kind, "append");

const stored = StoredEventSchema.parse({
  ...stream,
  eventId: uuidv7(),
  streamRevision: "1",
  eventNumber: "1",
  eventName: "catalog.document.changed",
  schemaVersion: 2,
  occurredAt: time,
  recordedAt: time,
  producerService: "distribution-smoke",
  context: {
    requestId: uuidv7(),
    correlationId: uuidv7(),
    causationId: null,
    actor: { kind: "system", subjectRef: "synthetic-fixture" },
  },
  payload: { title: "Synthetic document" },
});
assert.deepEqual(
  parseKafkaEnvelope(toKafkaEnvelopeRecord(stored).value),
  stored,
);

const upcasters = new UpcasterRegistry();
upcasters.register(stored.eventName, 1, (payload) => ({
  title: z.strictObject({ name: z.string() }).parse(payload).name,
}));
upcasters.setCurrentVersion(stored.eventName, 2);
assert.deepEqual(
  upcasters.upcast(stored.eventName, 1, { name: "Synthetic document" }),
  {
    version: 2,
    payload: stored.payload,
  },
);

const descriptor = defineEventDescriptor(
  {
    namespace: "catalog",
    aggregateType: "Document",
    eventName: "catalog.document.changed",
    schemaVersion: 2,
  },
  z.strictObject({ title: z.string() }),
);
const seen: Array<{ eventId: string; title: string }> = [];
const dispatcher = new TypedProjectionDispatcher([
  onProjectionEvents([descriptor], (_client, event) => {
    const identity: "Document" = event.aggregateType;
    assert.equal(identity, stream.aggregateType);
    seen.push({ eventId: event.eventId, title: event.payload.title });
  }),
]);
// This fixture tests API composition and dispatch without claiming database or
// Kafka integration. The full-stack test suite covers storage/transport.
const pool = {} as Pool;
const store = new PostgresEventStore(pool);
assert.ok(store instanceof PostgresEventStore);
const runtime = createTypedProjectionRuntime(
  pool,
  {
    name: "documents",
    generationId: uuidv7(),
  },
  dispatcher,
);
await runtime.target.apply(
  {} as PoolClient,
  stored,
  new AbortController().signal,
);
assert.deepEqual(seen, [
  { eventId: stored.eventId, title: "Synthetic document" },
]);
assert.equal(typeof KafkaProjectionRunner, "function");
console.log(
  "server consumer: aggregate, contracts, Kafka envelope, PostgreSQL API, typed projection, native Kafka loader and upcasting passed",
);
