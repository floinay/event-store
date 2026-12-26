import { StoredEventSchema, type StoredEvent } from "@event-store/contracts";

const fixedTime = "2026-01-01T00:00:00.000Z";

function id(index: number): string {
  return `019b0000-0000-7000-8000-${String(index).padStart(12, "0")}`;
}

export const itemA = id(101);
export const itemB = id(102);

interface FixtureInput {
  eventIndex: number;
  aggregateId: string;
  revision: number;
  eventNumber: number;
  eventName: string;
  schemaVersion: number;
  payload: Record<string, unknown>;
}

function event(input: FixtureInput): StoredEvent {
  return StoredEventSchema.parse({
    eventId: id(input.eventIndex),
    namespace: "inventory",
    aggregateType: "StockItem",
    aggregateId: input.aggregateId,
    streamRevision: String(input.revision),
    eventNumber: String(input.eventNumber),
    eventName: input.eventName,
    schemaVersion: input.schemaVersion,
    occurredAt: fixedTime,
    recordedAt: fixedTime,
    producerService: "inventory-demo",
    context: {
      requestId: id(input.eventIndex + 1_000),
      correlationId: id(input.eventIndex + 2_000),
      causationId: null,
      actor: { kind: "system", subjectRef: "synthetic-fixture" },
    },
    payload: input.payload,
  });
}

/**
 * Position values can be allocated before commit. Deliberately interleave
 * streams and use nonmonotonic eventNumber values to demonstrate that the
 * example follows stream revisions, not allocation order.
 */
export function inventoryFixture(): StoredEvent[] {
  return [
    event({
      eventIndex: 1,
      aggregateId: itemA,
      revision: 1,
      eventNumber: 2,
      eventName: "inventory.stock.received",
      schemaVersion: 1,
      payload: { units: "10" },
    }),
    event({
      eventIndex: 2,
      aggregateId: itemB,
      revision: 1,
      eventNumber: 1,
      eventName: "inventory.stock.received",
      schemaVersion: 2,
      payload: { quantity: "5" },
    }),
    event({
      eventIndex: 3,
      aggregateId: itemA,
      revision: 2,
      eventNumber: 3,
      eventName: "inventory.stock.reserved",
      schemaVersion: 1,
      payload: { quantity: "4" },
    }),
    event({
      eventIndex: 4,
      aggregateId: itemB,
      revision: 2,
      eventNumber: 4,
      eventName: "inventory.stock.reserved",
      schemaVersion: 1,
      payload: { quantity: "2" },
    }),
  ];
}
