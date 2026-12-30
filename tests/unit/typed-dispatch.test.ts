import { describe, expect, it, vi } from "vitest";
import { z } from "zod";
import type { Pool, PoolClient } from "pg";
import { inventoryFixture } from "../../examples/inventory/src/fixture.js";
import {
  defineEventRoute,
  defineEventDescriptor,
  onProjectionEvent,
  onProjectionEvents,
  createTypedProjectionRuntime,
  TypedProjectionDispatcher,
  UnsupportedProjectionEventVersion,
  type ProjectionPhase,
} from "@event-store/projection-runtime";

const identity = {
  namespace: "inventory",
  aggregateType: "StockItem",
  eventName: "inventory.stock.received",
  schemaVersion: 1,
} as const;
const payload = z.strictObject({ units: z.string() });
const client = {} as PoolClient;
const signal = new AbortController().signal;

describe("typed exact-identity projection routes", () => {
  it("narrows event payload and discriminants and provides the explicit phase", async () => {
    const seen: Array<{
      units: string;
      type: "StockItem";
      phase: ProjectionPhase;
    }> = [];
    const route = defineEventRoute(
      identity,
      payload,
      async (_client, event, context) => {
        seen.push({
          units: event.payload.units,
          type: event.aggregateType,
          phase: context.phase,
        });
      },
    );
    const dispatcher = new TypedProjectionDispatcher([route]);
    await dispatcher.handler("bootstrap")(
      client,
      inventoryFixture()[0]!,
      signal,
    );
    await dispatcher.handler()(client, inventoryFixture()[0]!, signal);
    expect(seen).toEqual([
      { units: "10", type: "StockItem", phase: "bootstrap" },
      { units: "10", type: "StockItem", phase: "live" },
    ]);
  });
  it("skips unrelated identities even with a known name; owned unknown versions and malformed payloads fail", async () => {
    const applied = vi.fn();
    const dispatcher = new TypedProjectionDispatcher([
      defineEventRoute(identity, payload, applied),
    ]);
    const apply = dispatcher.handler();
    const event = inventoryFixture()[0]!;
    await apply(client, { ...event, aggregateType: "Other" }, signal);
    await apply(client, { ...event, namespace: "different" }, signal);
    await apply(
      client,
      { ...event, eventName: "inventory.stock.unknown" },
      signal,
    );
    expect(applied).not.toHaveBeenCalled();
    await expect(
      apply(client, { ...event, schemaVersion: 2 }, signal),
    ).rejects.toBeInstanceOf(UnsupportedProjectionEventVersion);
    await expect(
      apply(client, { ...event, payload: { units: 5 } }, signal),
    ).rejects.toThrow();
    await expect(
      apply(
        client,
        { ...event, payload: { units: "5", unexpected: true } },
        signal,
      ),
    ).rejects.toThrow();
    expect(applied).not.toHaveBeenCalled();
  });
  it("permits multiple explicit versions, rejects duplicates and non-strict schemas", async () => {
    const first = defineEventRoute(identity, payload, () => undefined);
    const current = vi.fn();
    const second = defineEventRoute(
      { ...identity, schemaVersion: 2 },
      z.strictObject({ quantity: z.string() }),
      current,
    );
    const dispatcher = new TypedProjectionDispatcher([first, second]);
    await dispatcher.handler()(client, inventoryFixture()[1]!, signal);
    expect(current).toHaveBeenCalledWith(
      client,
      expect.objectContaining({ schemaVersion: 2, payload: { quantity: "5" } }),
      { phase: "live", signal },
    );
    expect(() => new TypedProjectionDispatcher([first, first])).toThrow(
      "duplicate",
    );
    expect(() =>
      defineEventRoute(
        identity,
        z.object({ units: z.string() }),
        () => undefined,
      ),
    ).toThrow("strict");
    expect(() =>
      defineEventRoute(
        { ...identity, schemaVersion: 0 },
        payload,
        () => undefined,
      ),
    ).toThrow("identity");
  });
  it("requires a direct-source dispatcher to be bound to only its proven namespace", () => {
    const route = defineEventRoute(identity, payload, () => undefined);
    const single = new TypedProjectionDispatcher([route]);
    expect(() => single.namespaceHandler(identity.namespace)).not.toThrow();
    expect(() => single.namespaceHandler("elsewhere")).toThrow(
      "single matching",
    );
    const mixed = new TypedProjectionDispatcher([
      route,
      defineEventRoute(
        { ...identity, namespace: "elsewhere" },
        payload,
        () => undefined,
      ),
    ]);
    expect(() => mixed.namespaceHandler(identity.namespace)).toThrow(
      "single matching",
    );
  });
  it("reuses one descriptor for independent projections and gives a union handler exact parsed versions", async () => {
    const first = defineEventDescriptor(identity, payload);
    const second = defineEventDescriptor(
      { ...identity, schemaVersion: 2 },
      z.strictObject({ quantity: z.string() }),
    );
    const seen: string[] = [];
    const another = vi.fn();
    const combined = new TypedProjectionDispatcher([
      onProjectionEvents([first, second], (_client, event) => {
        seen.push(
          event.schemaVersion === 1
            ? event.payload.units
            : event.payload.quantity,
        );
      }),
    ]);
    const independent = new TypedProjectionDispatcher([
      onProjectionEvent(first, another),
    ]);
    await combined.handler()(client, inventoryFixture()[0]!, signal);
    await combined.handler()(client, inventoryFixture()[1]!, signal);
    await independent.handler()(client, inventoryFixture()[0]!, signal);
    expect(seen).toEqual(["10", "5"]);
    expect(another).toHaveBeenCalledOnce();
    await expect(
      combined.handler()(
        client,
        { ...inventoryFixture()[1]!, schemaVersion: 3 },
        signal,
      ),
    ).rejects.toBeInstanceOf(UnsupportedProjectionEventVersion);
    await expect(
      combined.handler()(
        client,
        { ...inventoryFixture()[1]!, payload: { units: "10" } },
        signal,
      ),
    ).rejects.toThrow();
    expect(
      () =>
        new TypedProjectionDispatcher([
          onProjectionEvents([first, second], () => undefined),
          onProjectionEvent(first, () => undefined),
        ]),
    ).toThrow("duplicate");
  });
  it("binds typed live and bootstrap handlers to the same generation and rejects wrong manifest namespace", async () => {
    const route = defineEventDescriptor(identity, payload);
    const dispatcher = new TypedProjectionDispatcher([
      onProjectionEvent(route, () => undefined),
    ]);
    const query = vi.fn(async () => ({
      rows: [{ namespace: "elsewhere", event_count: "1", ready_at: null }],
    }));
    const runtime = createTypedProjectionRuntime(
      { query } as unknown as Pool,
      { name: "inventory", generationId: "gen" },
      dispatcher,
    );
    expect(runtime.target.runner.projectionIdentity).toEqual(
      runtime.target.checkpoint.projectionIdentity,
    );
    expect(() => runtime.createSourceBackfill("elsewhere")).toThrow(
      "single matching",
    );
    await expect(
      runtime.createSourceBackfill("inventory").runPage(),
    ).rejects.toThrow("namespace differs");
    expect(query).toHaveBeenCalledTimes(1);
  });
});
