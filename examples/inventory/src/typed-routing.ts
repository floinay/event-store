import { z } from "zod";
import type { Pool } from "pg";
import {
  createTypedProjectionRuntime,
  defineEventDescriptor,
  onProjectionEvents,
  TypedProjectionDispatcher,
  type ProjectionIdentity,
} from "@event-store/projection-runtime";

/** The same event contracts can be used by independent projections. */
export const receivedV1 = defineEventDescriptor(
  {
    namespace: "inventory",
    aggregateType: "StockItem",
    eventName: "inventory.stock.received",
    schemaVersion: 1,
  },
  z.strictObject({ units: z.string() }),
);
export const receivedV2 = defineEventDescriptor(
  {
    namespace: "inventory",
    aggregateType: "StockItem",
    eventName: "inventory.stock.received",
    schemaVersion: 2,
  },
  z.strictObject({ quantity: z.string() }),
);
export const reserved = defineEventDescriptor(
  {
    namespace: "inventory",
    aggregateType: "StockItem",
    eventName: "inventory.stock.reserved",
    schemaVersion: 1,
  },
  z.strictObject({ quantity: z.string() }),
);

/** A type-checked example of narrowing the handler union by event name and version.
 * The application owns model SQL and the operator owns generation lifecycle. */
export function inventoryProjection(pool: Pool, identity: ProjectionIdentity) {
  const dispatcher = new TypedProjectionDispatcher([
    onProjectionEvents(
      [receivedV1, receivedV2, reserved],
      async (client, event, { phase }) => {
        const amount =
          event.eventName === "inventory.stock.reserved"
            ? event.payload.quantity
            : event.schemaVersion === 1
              ? event.payload.units
              : event.payload.quantity;
        const delta =
          event.eventName === "inventory.stock.reserved"
            ? -BigInt(amount)
            : BigInt(amount);
        const eventId: string = event.eventId;
        const itemId: string = event.aggregateId;
        await client.query(
          "INSERT INTO inventory_deltas(event_id,item_id,delta,phase) VALUES ($1,$2,$3,$4)",
          [eventId, itemId, delta.toString(), phase],
        );
      },
    ),
  ]);
  const runtime = createTypedProjectionRuntime(pool, identity, dispatcher);
  return {
    liveTarget: runtime.target,
    backfill: runtime.createSourceBackfill("inventory", {
      pageSize: 128,
      afterBootstrap: async (client) => {
        await client.query("ANALYZE inventory_deltas");
      },
    }),
  };
}
