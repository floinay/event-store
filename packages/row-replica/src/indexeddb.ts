import type {
  BindingRecord,
  ReplicaAddress,
  ReplicaRow,
  ReplicaStorage,
  ReplicaTransaction,
} from "./storage.js";

interface StoredRow extends ReplicaRow, ReplicaAddress {
  slot: string;
}
interface PrincipalRecord {
  principal: string;
  epoch: string;
}

function request<T>(req: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    req.onsuccess = () => resolve(req.result);
    req.onerror = () =>
      reject(req.error ?? new Error("IndexedDB request failed"));
  });
}
// Queue a bounded number of native requests before awaiting their outcomes.
// This keeps each strict transaction live without creating an unbounded request fanout.
const BULK_REQUESTS = 64;
async function bulkRequests<Input, Result>(
  tx: IDBTransaction,
  inputs: readonly Input[],
  create: (input: Input) => IDBRequest<Result>,
): Promise<Result[]> {
  const results: Result[] = [];
  for (let i = 0; i < inputs.length; i += BULK_REQUESTS) {
    const pending: Promise<Result>[] = [];
    try {
      for (const input of inputs.slice(i, i + BULK_REQUESTS))
        pending.push(request(create(input)));
    } catch (error) {
      // A synchronous request creation failure must not leave earlier queued
      // writes committing independently; abort before awaiting their rejection.
      try {
        tx.abort();
      } catch {
        /* already inactive */
      }
      await Promise.allSettled(pending);
      throw error;
    }
    results.push(...(await Promise.all(pending)));
  }
  return results;
}
function completion(tx: IDBTransaction): Promise<void> {
  return new Promise((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = () =>
      reject(tx.error ?? new Error("IndexedDB transaction aborted"));
    tx.onerror = () => {
      /* default error handling aborts transaction */
    };
  });
}
function rowOf(row: StoredRow): ReplicaRow {
  return { entityId: row.entityId, revision: row.revision, state: row.state };
}

export interface IndexedDbReplicaOptions {
  readonly name?: string;
  readonly factory?: IDBFactory;
  readonly keyRange?: typeof IDBKeyRange;
}

/** Browser-native adapter. Every operation over one or more bindings uses a
 * transaction covering the epoch, binding metadata and row object stores. */
export class IndexedDbReplicaStorage implements ReplicaStorage {
  private constructor(
    private readonly db: IDBDatabase,
    private readonly ranges: typeof IDBKeyRange,
  ) {}

  static async open(
    options: IndexedDbReplicaOptions = {},
  ): Promise<IndexedDbReplicaStorage> {
    const factory = options.factory ?? globalThis.indexedDB;
    const ranges = options.keyRange ?? globalThis.IDBKeyRange;
    if (!factory || !ranges)
      throw new Error(
        "IndexedDB unavailable; use an explicit in-memory session if appropriate",
      );
    const req = factory.open(options.name ?? "event-store-row-replica-v1", 1);
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
      let blocked = false;
      req.onupgradeneeded = () => {
        const next = req.result;
        if (!next.objectStoreNames.contains("principals"))
          next.createObjectStore("principals", { keyPath: "principal" });
        if (!next.objectStoreNames.contains("bindings"))
          next.createObjectStore("bindings", {
            keyPath: ["principal", "binding"],
          });
        if (!next.objectStoreNames.contains("rows"))
          next.createObjectStore("rows", {
            keyPath: ["principal", "binding", "slot", "entityId"],
          });
      };
      req.onblocked = () => {
        blocked = true;
        reject(new Error("IndexedDB upgrade blocked by another connection"));
      };
      req.onerror = () =>
        reject(req.error ?? new Error("IndexedDB open failed"));
      req.onsuccess = () => {
        if (blocked) req.result.close();
        else resolve(req.result);
      };
    });
    db.onversionchange = () => db.close();
    return new IndexedDbReplicaStorage(db, ranges);
  }

  close(): void {
    this.db.close();
  }

  async transaction<T>(
    work: (tx: ReplicaTransaction) => Promise<T>,
  ): Promise<T> {
    const tx = this.db.transaction(
      ["principals", "bindings", "rows"],
      "readwrite",
      { durability: "strict" },
    );
    const done = completion(tx);
    // Prevent an early abort rejection becoming unhandled while a request is pending.
    void done.catch(() => undefined);
    const principals = tx.objectStore("principals");
    const bindings = tx.objectStore("bindings");
    const rows = tx.objectStore("rows");
    const prefix = (keys: string[]) =>
      this.ranges.bound(keys, [...keys, []], false, true);
    const view: ReplicaTransaction = {
      getPrincipalEpoch: async (principal) =>
        (await request<PrincipalRecord | undefined>(principals.get(principal)))
          ?.epoch,
      putPrincipalEpoch: async (principal, epoch) => {
        await request(principals.put({ principal, epoch }));
      },
      getBinding: async (address) =>
        request<BindingRecord | undefined>(
          bindings.get([address.principal, address.binding]),
        ),
      putBinding: async (record) => {
        await request(bindings.put(record));
      },
      getRow: async (address, slot, id) => {
        const row = await request<StoredRow | undefined>(
          rows.get([address.principal, address.binding, slot, id]),
        );
        return row && rowOf(row);
      },
      putRow: async (address, slot, row) => {
        await request(rows.put({ ...address, slot, ...row }));
      },
      deleteRow: async (address, slot, id) => {
        await request(
          rows.delete([address.principal, address.binding, slot, id]),
        );
      },
      hasRows: async (address, slot, ids) =>
        (
          await bulkRequests(tx, ids, (id) =>
            rows.getKey([address.principal, address.binding, slot, id]),
          )
        ).map((key) => key !== undefined),
      writeRows: async (address, slot, writes) => {
        // put returns a key, delete returns undefined; both can be enqueued together.
        await bulkRequests(tx, writes, (write) =>
          write.kind === "delete"
            ? (rows.delete([
                address.principal,
                address.binding,
                slot,
                write.entityId,
              ]) as IDBRequest<unknown>)
            : (rows.put({
                ...address,
                slot,
                ...write.row,
              }) as IDBRequest<unknown>),
        );
      },
      listRows: async (address, slot, after, limit) => {
        const keys = [address.principal, address.binding, slot];
        const range =
          after === undefined
            ? prefix(keys)
            : this.ranges.bound([...keys, after], [...keys, []], true, true);
        return new Promise<ReplicaRow[]>((resolve, reject) => {
          const result: ReplicaRow[] = [];
          const req = rows.openCursor(range);
          req.onerror = () =>
            reject(req.error ?? new Error("IndexedDB cursor failed"));
          req.onsuccess = () => {
            const cursor = req.result;
            if (!cursor || result.length >= limit) {
              resolve(result);
              return;
            }
            result.push(rowOf(cursor.value as StoredRow));
            if (result.length >= limit) resolve(result);
            else cursor.continue();
          };
        });
      },
      clearSlot: async (address, slot) => {
        await request(
          rows.delete(prefix([address.principal, address.binding, slot])),
        );
      },
      clearBindingRows: async (address) => {
        await request(
          rows.delete(prefix([address.principal, address.binding])),
        );
      },
      clearPrincipalData: async (principal) => {
        await request(rows.delete(prefix([principal])));
        await request(bindings.delete(prefix([principal])));
      },
    };
    try {
      const result = await work(view);
      await done;
      return result;
    } catch (error) {
      try {
        tx.abort();
      } catch {
        /* already completed/aborted */
      }
      await done.catch(() => undefined);
      throw error;
    }
  }
}
