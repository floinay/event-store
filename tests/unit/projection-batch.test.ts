import { createHash } from "node:crypto";
import { EventEmitter } from "node:events";
import { describe, expect, it } from "vitest";
import type { Pool } from "pg";
import {
  canonicalJson,
  partitionKey,
  uuidv7,
  type StoredEvent,
} from "@event-store/contracts";
import {
  ProjectionGenerationError,
  ProjectionGapError,
  ProjectionIntegrityError,
  ProjectionMetrics,
  ProjectionTransactionRunner,
  type ConsumedRecord,
} from "@event-store/projection-runtime";

function event(revision: number): StoredEvent {
  return {
    eventId: uuidv7(),
    namespace: "inventory",
    aggregateType: "Stock",
    aggregateId: "019fc9c9-84d4-754c-ba77-8a8a9d9c586a",
    streamRevision: String(revision),
    eventNumber: String(revision),
    eventName: "inventory.stock.received",
    schemaVersion: 1,
    occurredAt: "2026-08-04T10:12:18.120Z",
    recordedAt: "2026-08-04T10:12:18.120Z",
    producerService: "inventory-command",
    context: {
      requestId: uuidv7(),
      correlationId: uuidv7(),
      causationId: null,
      actor: { kind: "service", subjectRef: "inventory-command" },
    },
    payload: { quantity: "1" },
  };
}

function record(event: StoredEvent, offset: bigint): ConsumedRecord {
  const value = canonicalJson(event);
  return {
    topic: "rebuild-events",
    partition: 0,
    offset,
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
  };
}

// This is a stateful transaction double, not a PostgreSQL integration test.
// SQL statements are recognized narrowly so unknown queries fail the test.
class TransactionDouble extends EventEmitter {
  checkpoint: string | undefined = "0";
  generationStatus = "building";
  inbox = new Map<string, string>();
  model: string[] = [];
  commands: string[] = [];
  connections = 0;
  private pending:
    | {
        checkpoint: string | undefined;
        inbox: Map<string, string>;
        model: string[];
      }
    | undefined;

  readonly pool = {
    connect: async () => {
      this.connections++;
      return this;
    },
  } as unknown as Pool;

  release(): void {}

  async query(
    sql: string,
    values: string[] = [],
  ): Promise<{
    rows: object[];
    rowCount?: number;
  }> {
    if (sql === "BEGIN") {
      this.commands.push("begin");
      this.pending = {
        checkpoint: this.checkpoint,
        inbox: new Map(this.inbox),
        model: [...this.model],
      };
      return { rows: [] };
    }
    const pending = this.pending!;
    if (sql === "COMMIT") {
      this.commands.push("commit");
      this.checkpoint = pending.checkpoint;
      this.inbox = pending.inbox;
      this.model = pending.model;
      this.pending = undefined;
      return { rows: [] };
    }
    if (sql === "ROLLBACK") {
      this.commands.push("rollback");
      this.pending = undefined;
      return { rows: [] };
    }
    if (sql.startsWith("SELECT status")) {
      this.commands.push("lock-generation");
      expect(sql).toContain("FOR SHARE");
      return { rows: [{ status: this.generationStatus }] };
    }
    if (sql.startsWith("SELECT next_offset")) {
      this.commands.push("lock-checkpoint");
      return {
        rows:
          pending.checkpoint === undefined
            ? []
            : [{ next_offset: pending.checkpoint }],
      };
    }
    if (sql.startsWith("INSERT INTO projection_runtime.inbox")) {
      this.commands.push("inbox");
      if (pending.inbox.has(values[2]!)) return { rows: [], rowCount: 0 };
      pending.inbox.set(values[2]!, values[3]!);
      return { rows: [], rowCount: 1 };
    }
    if (sql.startsWith("SELECT envelope_sha256")) {
      const hash = pending.inbox.get(values[2]!);
      return { rows: hash === undefined ? [] : [{ envelope_sha256: hash }] };
    }
    if (sql.startsWith("INSERT INTO projection_runtime.checkpoints")) {
      this.commands.push("advance-checkpoint");
      pending.checkpoint = values[4];
      return { rows: [] };
    }
    if (sql === "model mutation") {
      this.commands.push("model");
      pending.model.push(values[0]!);
      return { rows: [] };
    }
    throw new Error("unexpected query: " + sql);
  }
}

function setup() {
  const db = new TransactionDouble();
  const metrics = new ProjectionMetrics();
  const runner = new ProjectionTransactionRunner(
    db.pool,
    { name: "inventory", generationId: uuidv7() },
    (stored) => stored,
    undefined,
    metrics,
  );
  return { db, runner, metrics };
}

describe("bounded projection batch", () => {
  it("locks once, applies in order and commits the final checkpoint once", async () => {
    const { db, runner, metrics } = setup();
    const a = event(1);
    const b = event(2);
    const result = await runner.processBatch(
      [record(a, 0n), record(b, 1n)],
      async (client, e) => {
        await client.query("model mutation", [e.eventId]);
      },
    );
    expect(result).toEqual({
      records: ["processed", "processed"],
      nextOffset: 2n,
    });
    expect(db.model).toEqual([a.eventId, b.eventId]);
    expect(db.checkpoint).toBe("2");
    expect(db.commands).toEqual([
      "begin",
      "lock-checkpoint",
      "inbox",
      "model",
      "inbox",
      "model",
      "advance-checkpoint",
      "commit",
    ]);
    expect(metrics.prometheus()).toContain(
      "event_store_projection_db_transaction_duration_seconds_count 1",
    );
  });

  it("rolls back every mutation and the checkpoint if a later handler fails; retries safely", async () => {
    const { db, runner } = setup();
    const a = event(1);
    const b = event(2);
    const batch = [record(a, 0n), record(b, 1n)];
    await expect(
      runner.processBatch(batch, async (client, e) => {
        await client.query("model mutation", [e.eventId]);
        if (e.eventId === b.eventId) throw new Error("simulate failed handler");
      }),
    ).rejects.toThrow("simulate failed handler");
    expect(db.model).toEqual([]);
    expect(db.inbox.size).toBe(0);
    expect(db.checkpoint).toBe("0");
    expect(db.commands.at(-1)).toBe("rollback");
    await runner.processBatch(batch, async (client, e) => {
      await client.query("model mutation", [e.eventId]);
    });
    expect(db.model).toEqual([a.eventId, b.eventId]);
    expect(db.checkpoint).toBe("2");
    await expect(
      runner.processBatch(batch, async () => {
        throw new Error("duplicate reached handler");
      }),
    ).resolves.toEqual({ records: ["duplicate", "duplicate"], nextOffset: 2n });
    expect(db.model).toEqual([a.eventId, b.eventId]);
  });

  it("handles a retried committed prefix and a repeated event ID at a new offset", async () => {
    const { db, runner } = setup();
    const a = event(1);
    const b = event(2);
    await runner.processBatch([record(a, 0n)], async (client, e) => {
      await client.query("model mutation", [e.eventId]);
    });
    await expect(
      runner.processBatch(
        [record(a, 0n), record(a, 1n), record(b, 2n)],
        async (client, e) => {
          await client.query("model mutation", [e.eventId]);
        },
      ),
    ).resolves.toEqual({
      records: ["duplicate", "duplicate", "processed"],
      nextOffset: 3n,
    });
    expect(db.model).toEqual([a.eventId, b.eventId]);
    expect(db.inbox.size).toBe(2);
  });

  it("rejects a repeated event ID whose canonical envelope has changed", async () => {
    const { db, runner } = setup();
    const a = event(1);
    await expect(
      runner.processBatch(
        [record(a, 0n), record({ ...a, payload: { quantity: "2" } }, 1n)],
        async (client, e) => {
          await client.query("model mutation", [e.eventId]);
        },
      ),
    ).rejects.toBeInstanceOf(ProjectionIntegrityError);
    expect(db.checkpoint).toBe("0");
    expect(db.model).toEqual([]);
    expect(db.inbox.size).toBe(0);
  });

  it("locks a building generation before replay writes and refuses a retired generation", async () => {
    const { db, runner } = setup();
    const a = record(event(1), 0n);
    const b = record(event(2), 1n);
    const apply = async () => undefined;
    db.generationStatus = "active";
    await expect(
      runner.processBatch([a, b], apply, { requireBuildingGeneration: true }),
    ).rejects.toBeInstanceOf(ProjectionGenerationError);
    expect(db.commands).toEqual(["begin", "lock-generation", "rollback"]);
    expect(db.checkpoint).toBe("0");
    db.generationStatus = "building";
    await expect(
      runner.processBatch([a, b], apply, { requireBuildingGeneration: true }),
    ).resolves.toMatchObject({ nextOffset: 2n });
    db.generationStatus = "retired";
    await expect(
      runner.process(record(event(3), 2n), apply, {
        requireBuildingGeneration: true,
      }),
    ).rejects.toBeInstanceOf(ProjectionGenerationError);
    expect(db.checkpoint).toBe("2");
  });

  it("refuses uninitialized or gapped durable checkpoints", async () => {
    const { db, runner } = setup();
    const a = event(1);
    db.checkpoint = undefined;
    await expect(
      runner.processBatch([record(a, 0n)], async () => undefined),
    ).rejects.toThrow("initialized durable checkpoint");
    db.checkpoint = "0";
    await expect(
      runner.processBatch([record(a, 2n)], async () => undefined),
    ).rejects.toBeInstanceOf(ProjectionGapError);
    expect(db.inbox.size).toBe(0);
    expect(db.checkpoint).toBe("0");
  });

  it("rejects empty, oversized, cross-partition, nonconsecutive and invalid envelopes before connecting", async () => {
    const { db, runner } = setup();
    const a = record(event(1), 0n);
    const b = record(event(2), 1n);
    const apply = async () => undefined;
    await expect(runner.processBatch([], apply)).rejects.toBeInstanceOf(
      RangeError,
    );
    await expect(
      runner.processBatch([a, b], apply, { maxRecords: 1 }),
    ).rejects.toBeInstanceOf(RangeError);
    await expect(
      runner.processBatch([a, b], apply, { maxRecords: 1001 }),
    ).rejects.toBeInstanceOf(TypeError);
    await expect(
      runner.processBatch([a, { ...b, partition: 1 }], apply),
    ).rejects.toBeInstanceOf(ProjectionGapError);
    await expect(
      runner.processBatch([a, { ...b, offset: 2n }], apply),
    ).rejects.toBeInstanceOf(ProjectionGapError);
    await expect(
      runner.processBatch(
        [a, { ...b, headers: { ...b.headers, envelopeHash: "0".repeat(64) } }],
        apply,
      ),
    ).rejects.toBeInstanceOf(ProjectionIntegrityError);
    expect(db.connections).toBe(0);
  });
});
