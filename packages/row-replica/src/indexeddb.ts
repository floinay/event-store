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
