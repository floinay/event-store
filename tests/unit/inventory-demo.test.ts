import { describe, expect, it } from "vitest";
import {
  inventoryFixture,
  itemA,
  itemB,
} from "../../examples/inventory/src/fixture.js";
import {
  loadStock,
  MemoryInventoryView,
  rebuildInventory,
} from "../../examples/inventory/src/inventory.js";

describe("synthetic inventory projection", () => {
  const expected = [
    {
      aggregateId: itemA,
      revision: "2",
      onHand: "10",
      reserved: "4",
      available: "6",
    },
    {
      aggregateId: itemB,
      revision: "2",
      onHand: "5",
      reserved: "2",
      available: "3",
    },
  ];

  it("upcasts an old payload and reconstructs a single stream", () => {
    const history = inventoryFixture();
    const itemHistory = history.filter((event) => event.aggregateId === itemA);
    expect(loadStock(itemHistory)).toEqual({
      revision: 2n,
      state: { onHand: 10n, reserved: 4n },
    });
    expect(itemHistory[0]?.payload).toEqual({ units: "10" });
    expect(() => loadStock(history)).toThrow("multiple items");
  });

  it("projects interleaved streams and rebuilds the same read model", () => {
    const history = inventoryFixture();
    const view = new MemoryInventoryView();
    for (const event of history) expect(view.apply(event)).toBe("processed");
    expect(view.snapshot()).toEqual(expected);
    expect(rebuildInventory(history).snapshot()).toEqual(expected);
  });

  it("does not apply a duplicate, even after later revisions", () => {
    const history = inventoryFixture();
    const view = rebuildInventory(history);
    expect(view.apply(history[0]!)).toBe("duplicate");
    expect(view.apply(history[2]!)).toBe("duplicate");
    expect(view.snapshot()).toEqual(expected);
  });

  it("rejects a reused event ID that has different original content", () => {
    const history = inventoryFixture();
    const view = rebuildInventory(history);
    expect(() =>
      view.apply({ ...history[0]!, payload: { units: "99" } }),
    ).toThrow("event ID reused");
    expect(view.snapshot()).toEqual(expected);
  });

  it("rejects missing revisions, malformed payloads and impossible reservations without partial updates", () => {
    const history = inventoryFixture();
    const view = new MemoryInventoryView();
    expect(() => view.apply(history[2]!)).toThrow("revision gap");
    expect(view.snapshot()).toEqual([]);
    view.apply(history[0]!);
    const before = view.snapshot();
    expect(() =>
      view.apply({ ...history[2]!, payload: { quantity: "0" } }),
    ).toThrow();
    expect(() =>
      view.apply({ ...history[2]!, payload: { quantity: "11" } }),
    ).toThrow("insufficient stock");
    expect(view.snapshot()).toEqual(before);
    expect(view.apply(history[2]!)).toBe("processed");
  });
});
