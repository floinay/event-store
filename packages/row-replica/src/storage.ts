export type JsonValue =
  | null
  | boolean
  | number
  | string
  | JsonValue[]
  | { [key: string]: JsonValue };

export interface ReplicaAddress {
  readonly principal: string;
  readonly binding: string;
}

/** The server authority, not a cursor, identifies the scope and generation. */
export interface ReplicaFence {
  readonly scope: string;
  readonly generation: string;
}

export interface ReplicaPosition {
  readonly cursor: string;
  readonly revision: string;
}

export interface ReplicaRow {
  readonly entityId: string;
  readonly revision: string;
  readonly state: JsonValue;
}

export interface ActiveReplica {
  readonly slot: string;
  readonly position: ReplicaPosition;
  readonly rowCount: number;
}

export interface StagedReplica extends ActiveReplica {
  readonly snapshotId: string;
  readonly base: ReplicaPosition;
  readonly nextAfter: string | null;
  readonly pages: number;
}

export interface BindingRecord extends ReplicaAddress {
  readonly fence: ReplicaFence;
  readonly incarnation: string;
  readonly lastSlot: string;
  readonly active: ActiveReplica | null;
  readonly staging: StagedReplica | null;
  readonly needsSnapshot: boolean;
}

/** Optional bulk capability, still executed inside the same transaction. A custom
 * storage implementation may omit it and retain the existing row-at-a-time path. */
export type ReplicaRowWrite =
  | { readonly kind: "put"; readonly row: ReplicaRow }
  | { readonly kind: "delete"; readonly entityId: string };

export interface ReplicaTransaction {
  getPrincipalEpoch(principal: string): Promise<string | undefined>;
  putPrincipalEpoch(principal: string, epoch: string): Promise<void>;
  getBinding(address: ReplicaAddress): Promise<BindingRecord | undefined>;
  putBinding(record: BindingRecord): Promise<void>;
  getRow(
    address: ReplicaAddress,
    slot: string,
    entityId: string,
  ): Promise<ReplicaRow | undefined>;
  putRow(address: ReplicaAddress, slot: string, row: ReplicaRow): Promise<void>;
  deleteRow(
    address: ReplicaAddress,
    slot: string,
    entityId: string,
  ): Promise<void>;
  /** Return existence in the same order as entityIds, without loading row state. */
  hasRows?(
    address: ReplicaAddress,
    slot: string,
    entityIds: readonly string[],
  ): Promise<boolean[]>;
  /** Apply distinct final row writes atomically within this transaction. */
  writeRows?(
    address: ReplicaAddress,
    slot: string,
    writes: readonly ReplicaRowWrite[],
  ): Promise<void>;
  listRows(
    address: ReplicaAddress,
    slot: string,
    after: string | undefined,
    limit: number,
  ): Promise<ReplicaRow[]>;
  clearSlot(address: ReplicaAddress, slot: string): Promise<void>;
  clearBindingRows(address: ReplicaAddress): Promise<void>;
  /** Retain the principal epoch while clearing all of that principal's rows and binding metadata. */
  clearPrincipalData(principal: string): Promise<void>;
}

/** A transaction either commits all writes or rolls back all of them. Work must
 * await only transaction methods, never network/timers; IndexedDB transactions
 * auto-complete when there are no outstanding requests. */
export interface ReplicaStorage {
  transaction<T>(work: (tx: ReplicaTransaction) => Promise<T>): Promise<T>;
}

interface StoredRow extends ReplicaAddress, ReplicaRow {
  slot: string;
}
interface MemoryState {
  principals: Map<string, string>;
  bindings: Map<string, BindingRecord>;
  rows: Map<string, StoredRow>;
}
function bindingKey(address: ReplicaAddress): string {
  return JSON.stringify([address.principal, address.binding]);
}
function rowKey(
  address: ReplicaAddress,
  slot: string,
  entityId: string,
): string {
  return JSON.stringify([address.principal, address.binding, slot, entityId]);
}
function rowOf(row: StoredRow): ReplicaRow {
  return { entityId: row.entityId, revision: row.revision, state: row.state };
}

/** Deterministic reference/test adapter; not for large production collections.
 * Copies its complete in-memory state to supply rollback semantics. */
export class MemoryReplicaStorage implements ReplicaStorage {
  private state: MemoryState = {
    principals: new Map(),
    bindings: new Map(),
    rows: new Map(),
  };
  private tail: Promise<void> = Promise.resolve();

  async transaction<T>(
    work: (tx: ReplicaTransaction) => Promise<T>,
  ): Promise<T> {
    const previous = this.tail;
    let release!: () => void;
    this.tail = new Promise((resolve) => {
      release = resolve;
    });
    await previous;
    try {
      const next = structuredClone(this.state);
      const same = (row: ReplicaAddress, address: ReplicaAddress) =>
        row.principal === address.principal && row.binding === address.binding;
      const tx: ReplicaTransaction = {
        getPrincipalEpoch: async (principal) => next.principals.get(principal),
        putPrincipalEpoch: async (principal, epoch) => {
          next.principals.set(principal, epoch);
        },
        getBinding: async (address) =>
          structuredClone(next.bindings.get(bindingKey(address))),
        putBinding: async (record) => {
          next.bindings.set(bindingKey(record), structuredClone(record));
        },
        getRow: async (address, slot, id) => {
          const row = next.rows.get(rowKey(address, slot, id));
          return row && structuredClone(rowOf(row));
        },
        putRow: async (address, slot, row) => {
          next.rows.set(
            rowKey(address, slot, row.entityId),
            structuredClone({ ...address, slot, ...row }),
          );
        },
        deleteRow: async (address, slot, id) => {
          next.rows.delete(rowKey(address, slot, id));
        },
        hasRows: async (address, slot, ids) =>
          ids.map((id) => next.rows.has(rowKey(address, slot, id))),
        writeRows: async (address, slot, writes) => {
          for (const write of writes) {
            if (write.kind === "delete")
              next.rows.delete(rowKey(address, slot, write.entityId));
            else
              next.rows.set(
                rowKey(address, slot, write.row.entityId),
                structuredClone({ ...address, slot, ...write.row }),
              );
          }
        },
        listRows: async (address, slot, after, limit) =>
          [...next.rows.values()]
            .filter(
              (row) =>
                same(row, address) &&
                row.slot === slot &&
                (after === undefined || row.entityId > after),
            )
            .sort((a, b) =>
              a.entityId < b.entityId ? -1 : a.entityId > b.entityId ? 1 : 0,
            )
            .slice(0, limit)
            .map((row) => structuredClone(rowOf(row))),
        clearSlot: async (address, slot) => {
          for (const [key, row] of next.rows)
            if (same(row, address) && row.slot === slot) next.rows.delete(key);
        },
        clearBindingRows: async (address) => {
          for (const [key, row] of next.rows)
            if (same(row, address)) next.rows.delete(key);
        },
        clearPrincipalData: async (principal) => {
          for (const [key, row] of next.rows)
            if (row.principal === principal) next.rows.delete(key);
          for (const [key, binding] of next.bindings)
            if (binding.principal === principal) next.bindings.delete(key);
        },
      };
      const result = await work(tx);
      this.state = next;
      return result;
    } finally {
      release();
    }
  }
}
