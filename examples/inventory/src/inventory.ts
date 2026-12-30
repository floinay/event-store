import { reconstruct } from "@event-store/aggregate-sdk";
import {
  canonicalJson,
  StoredEventSchema,
  type StoredEvent,
} from "@event-store/contracts";
import {
  createProjectionEventTransformer,
  ProjectionPayloadSchemas,
} from "@event-store/projection-runtime";
import { UpcasterRegistry } from "@event-store/upcasting";
import { z } from "zod";

const quantity = z.string().regex(/^[1-9][0-9]*$/);
const receivedV1 = z.strictObject({ units: quantity });
const currentPayload = z.strictObject({ quantity });

const upcasters = new UpcasterRegistry();
upcasters.register("inventory.stock.received", 1, (payload) => ({
  quantity: receivedV1.parse(payload).units,
}));
upcasters.setCurrentVersion("inventory.stock.received", 2);
upcasters.setCurrentVersion("inventory.stock.reserved", 1);

const schemas = new ProjectionPayloadSchemas();
schemas.register("inventory.stock.received", 2, currentPayload);
schemas.register("inventory.stock.reserved", 1, currentPayload);

const transform = createProjectionEventTransformer(upcasters, schemas);

export interface Stock {
  readonly onHand: bigint;
  readonly reserved: bigint;
}

type StockEvent =
  | { kind: "received"; quantity: bigint }
  | { kind: "reserved"; quantity: bigint };

const emptyStock: Stock = { onHand: 0n, reserved: 0n };

function decode(stored: StoredEvent): StockEvent {
  if (stored.namespace !== "inventory" || stored.aggregateType !== "StockItem")
    throw new Error("not an inventory stock event");
  const current = transform(stored);
  const units = BigInt(currentPayload.parse(current.payload).quantity);
  switch (current.eventName) {
    case "inventory.stock.received":
      return { kind: "received", quantity: units };
    case "inventory.stock.reserved":
      return { kind: "reserved", quantity: units };
    default:
      throw new Error("unknown inventory event");
  }
}

function evolve(state: Readonly<Stock>, event: Readonly<StockEvent>): Stock {
  if (event.kind === "received")
    return { ...state, onHand: state.onHand + event.quantity };

  const reserved = state.reserved + event.quantity;
  if (reserved > state.onHand) throw new Error("insufficient stock");
  return { ...state, reserved };
}

/** Reconstruct one item's authoritative history using the public aggregate SDK. */
export function loadStock(history: readonly StoredEvent[]) {
  const aggregateId = history[0]?.aggregateId;
  if (history.some((event) => event.aggregateId !== aggregateId))
    throw new Error("aggregate history contains multiple items");
  return reconstruct({ initial: emptyStock, evolve, decode }, history);
}

interface ProjectedStock extends Stock {
  readonly revision: bigint;
}

/**
 * A deterministic, process-local teaching model. It uses the public projection
 * payload transformer but NOT the PostgreSQL transaction runner. Its Map-based
 * inbox is intentionally volatile: there is no crash durability, Kafka offset
 * coordination or concurrent worker support here.
 */
export class MemoryInventoryView {
  readonly #stock = new Map<string, ProjectedStock>();
  readonly #inbox = new Map<string, string>();

  apply(raw: StoredEvent): "processed" | "duplicate" {
    const event = StoredEventSchema.parse(raw);
    // Compare the original canonical envelope, before schema upcasting.
    const fingerprint = canonicalJson(event);
    const previous = this.#inbox.get(event.eventId);
    if (previous !== undefined) {
      if (previous !== fingerprint)
        throw new Error("event ID reused with different content");
      return "duplicate";
    }

    const prior = this.#stock.get(event.aggregateId) ?? {
      ...emptyStock,
      revision: 0n,
    };
    const revision = BigInt(event.streamRevision);
    if (revision !== prior.revision + 1n)
      throw new Error("inventory event revision gap or conflict");

    // Validate and evolve before making either in-memory update. Real
    // projection code relies on the database transaction instead.
    const next = evolve(prior, decode(event));
    this.#stock.set(event.aggregateId, { ...next, revision });
    this.#inbox.set(event.eventId, fingerprint);
    return "processed";
  }

  snapshot() {
    return [...this.#stock.entries()]
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([aggregateId, state]) => ({
        aggregateId,
        revision: state.revision.toString(),
        onHand: state.onHand.toString(),
        reserved: state.reserved.toString(),
        available: (state.onHand - state.reserved).toString(),
      }));
  }
}

/** Rebuild a fresh view by feeding immutable, correctly ordered fixture events. */
export function rebuildInventory(history: readonly StoredEvent[]) {
  const view = new MemoryInventoryView();
  for (const event of history) view.apply(event);
  return view;
}
