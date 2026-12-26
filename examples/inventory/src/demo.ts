import { inventoryFixture } from "./fixture.js";
import { MemoryInventoryView, rebuildInventory } from "./inventory.js";

const events = inventoryFixture();
const view = new MemoryInventoryView();

const outcomes = events.map((event) => ({
  eventId: event.eventId,
  outcome: view.apply(event),
}));

const duplicate = view.apply(events[0]!);
const rebuilt = rebuildInventory(events).snapshot();
const snapshot = view.snapshot();

console.log(
  JSON.stringify(
    {
      scope: "in-memory examples only; no database or Kafka durability claim",
      outcomes,
      duplicate,
      snapshot,
      replayMatches: JSON.stringify(snapshot) === JSON.stringify(rebuilt),
    },
    null,
    2,
  ),
);
