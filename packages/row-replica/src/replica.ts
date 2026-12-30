import type {
  ActiveReplica,
  BindingRecord,
  JsonValue,
  ReplicaAddress,
  ReplicaFence,
  ReplicaPosition,
  ReplicaRow,
  ReplicaRowWrite,
  ReplicaStorage,
  ReplicaTransaction,
  StagedReplica,
} from "./storage.js";

export class ReplicaProtocolError extends Error {}
export class ReplicaFenceError extends Error {}
export class ReplicaSessionExpired extends Error {}
export class ReplicaLimitError extends Error {}
export class ReplicaStaleReadError extends Error {}

export interface SnapshotPage extends ReplicaPosition {
  readonly snapshotId: string;
  /** Server authority metadata; both are required if either is supplied. */
  readonly scope?: string;
  readonly generation?: string;
  readonly rows: readonly ReplicaRow[];
  readonly nextAfter?: string;
}

export type RowChange = ReplicaPosition & { readonly entityId: string } & (
    | { readonly kind: "upsert"; readonly state: JsonValue }
    | { readonly kind: "delete" }
  );

export interface ReplicaLimits {
  readonly maxRows?: number;
  readonly maxPageRows?: number;
  readonly maxBatchChanges?: number;
  readonly maxPages?: number;
  readonly maxStateBytes?: number;
  readonly maxBatchBytes?: number;
}

type Limits = Required<ReplicaLimits>;
const defaults: Limits = {
  maxRows: 100_000,
  maxPageRows: 500,
  maxBatchChanges: 500,
  maxPages: 100_000,
  maxStateBytes: 256 * 1024,
  maxBatchBytes: 4 * 1024 * 1024,
};

function limitsOf(limits: ReplicaLimits): Limits {
  const result = { ...defaults, ...limits };
  for (const value of Object.values(result))
    if (!Number.isSafeInteger(value) || value < 1)
      throw new RangeError("Replica limits must be positive safe integers");
  if (result.maxPageRows >= Number.MAX_SAFE_INTEGER)
    throw new RangeError("maxPageRows is too large");
  return result;
}
function stringOf(value: unknown, label: string, max = 1024): string {
  if (typeof value !== "string" || value.length === 0 || value.length > max)
    throw new ReplicaProtocolError(`Invalid ${label}`);
  return value;
}
function revisionOf(value: unknown): bigint {
  if (typeof value !== "string" || !/^(0|[1-9][0-9]{0,39})$/.test(value))
    throw new ReplicaProtocolError("Invalid decimal revision");
  return BigInt(value);
}
function positionOf(value: ReplicaPosition): ReplicaPosition {
  stringOf(value.cursor, "cursor", 8192);
  revisionOf(value.revision);
  return { cursor: value.cursor, revision: value.revision };
}
function fenceOf(fence: ReplicaFence): ReplicaFence {
  return Object.freeze({
    scope: stringOf(fence.scope, "scope"),
    generation: stringOf(fence.generation, "generation"),
  });
}
function sameFence(a: ReplicaFence, b: ReplicaFence): boolean {
  return a.scope === b.scope && a.generation === b.generation;
}
function samePosition(a: ReplicaPosition, b: ReplicaPosition): boolean {
  return a.revision === b.revision && a.cursor === b.cursor;
}
function increment(value: string): string {
  return (BigInt(value) + 1n).toString();
}

/** Copy and validate JSON values before storage; enforce depth, value count and bytes. */
function stateOf(
  value: unknown,
  limit: number,
): { state: JsonValue; bytes: number } {
  let nodes = 0;
  let characters = 0;
  const account = (length: number): void => {
    characters += length;
    if (characters > limit)
      throw new ReplicaLimitError("Row state exceeds byte limit");
  };
  const visit = (v: unknown, depth: number): void => {
    account(1);
    if (++nodes > limit || depth > 64)
      throw new ReplicaLimitError("Row state exceeds shape limits");
    if (v === null || typeof v === "boolean") return;
    if (typeof v === "string") {
      account(v.length);
      return;
    }
    if (typeof v === "number" && Number.isFinite(v)) return;
    if (Array.isArray(v)) {
      for (const item of v) visit(item, depth + 1);
      return;
    }
    if (
      typeof v === "object" &&
      v !== null &&
      (Object.getPrototypeOf(v) === Object.prototype ||
        Object.getPrototypeOf(v) === null)
    ) {
      for (const [key, item] of Object.entries(v)) {
        account(key.length);
        visit(item, depth + 1);
      }
      return;
    }
    throw new ReplicaProtocolError("Row state must be JSON");
  };
  visit(value, 0);
  const json = JSON.stringify(value);
  if (json === undefined)
    throw new ReplicaProtocolError("Row state must be JSON");
  const bytes = new TextEncoder().encode(json).byteLength;
  if (bytes > limit)
    throw new ReplicaLimitError("Row state exceeds byte limit");
  return { state: JSON.parse(json) as JsonValue, bytes };
}
function snapshotOf(page: SnapshotPage, limits: Limits): SnapshotPage {
  const position = positionOf(page);
  const snapshotId = stringOf(page.snapshotId, "snapshot ID");
  if (!Array.isArray(page.rows) || page.rows.length > limits.maxPageRows)
    throw new ReplicaLimitError("Snapshot page exceeds row limit");
  let bytes = 0;
  const ids = new Set<string>();
  const rows = page.rows.map((row) => {
    const entityId = stringOf(row.entityId, "entity ID");
    const revision = revisionOf(row.revision);
    if (revision === 0n || revision > revisionOf(position.revision))
      throw new ReplicaProtocolError("Row revision outside snapshot");
    if (ids.has(entityId))
      throw new ReplicaProtocolError("Duplicate snapshot entity");
    ids.add(entityId);
    const checked = stateOf(row.state, limits.maxStateBytes);
    bytes += checked.bytes;
    if (bytes > limits.maxBatchBytes)
      throw new ReplicaLimitError("Snapshot page exceeds byte limit");
    return { entityId, revision: row.revision, state: checked.state };
  });
  if (
    page.nextAfter !== undefined &&
    (rows.length === 0 ||
      stringOf(page.nextAfter, "page continuation") !== rows.at(-1)?.entityId)
  ) {
    throw new ReplicaProtocolError("Continuation must identify the last row");
  }
  const authority =
    page.scope !== undefined || page.generation !== undefined
      ? fenceOf({ scope: page.scope!, generation: page.generation! })
      : undefined;
  return {
    ...position,
    snapshotId,
    ...(authority ?? {}),
    rows,
    ...(page.nextAfter !== undefined ? { nextAfter: page.nextAfter } : {}),
  };
}
function changesOf(changes: readonly RowChange[], limits: Limits): RowChange[] {
  if (!Array.isArray(changes) || changes.length > limits.maxBatchChanges)
    throw new ReplicaLimitError("Change batch exceeds count limit");
  let bytes = 0;
  let previous: ReplicaPosition | undefined;
  return changes.map((change) => {
    const position = positionOf(change),
      entityId = stringOf(change.entityId, "entity ID");
    if (revisionOf(position.revision) === 0n)
      throw new ReplicaProtocolError("Changes require positive revisions");
    if (
      previous &&
      (revisionOf(position.revision) < revisionOf(previous.revision) ||
        (position.revision === previous.revision &&
          position.cursor !== previous.cursor))
    )
      throw new ReplicaProtocolError("Unordered or conflicting change batch");
    previous = position;
    if (change.kind === "delete")
      return { ...position, entityId, kind: "delete" };
    if (change.kind !== "upsert")
      throw new ReplicaProtocolError("Unknown row change");
    const checked = stateOf(change.state, limits.maxStateBytes);
    bytes += checked.bytes;
    if (bytes > limits.maxBatchBytes)
      throw new ReplicaLimitError("Change batch exceeds byte limit");
    return { ...position, entityId, kind: "upsert", state: checked.state };
  });
}
function planChanges(
  from: ReplicaPosition,
  changes: readonly RowChange[],
): {
  position: ReplicaPosition;
  changes: RowChange[];
  duplicates: number;
} | null {
  let position = from;
  const planned: RowChange[] = [];
  let duplicates = 0;
  for (const change of changes) {
    const revision = revisionOf(change.revision),
      current = revisionOf(position.revision);
    if (revision < current) {
      duplicates++;
      continue;
    }
    if (revision === current) {
      if (change.cursor !== position.cursor) return null;
      duplicates++;
      continue;
    }
    if (revision !== current + 1n || change.cursor === position.cursor)
      return null;
    planned.push(change);
    position = { cursor: change.cursor, revision: change.revision };
  }
  return { position, changes: planned, duplicates };
}
async function applyRows(
  tx: ReplicaTransaction,
  address: ReplicaAddress,
  active: ActiveReplica,
  changes: readonly RowChange[],
  maxRows: number,
): Promise<number> {
  let count = active.rowCount;
  if (tx.hasRows && tx.writeRows) {
    // Only existence matters for the ordered row-limit check. Fetch it once
    // per unique ID, simulate every ordered change (including intermediate
    // row counts), then write only distinct final mutations.
    const ids = [...new Set(changes.map((change) => change.entityId))];
    const present = await tx.hasRows(address, active.slot, ids);
    if (present.length !== ids.length)
      throw new ReplicaProtocolError(
        "Storage existence result length mismatch",
      );
    const initial = new Map(ids.map((id, i) => [id, present[i]!]));
    const exists = new Map(initial);
    const final = new Map<string, ReplicaRowWrite>();
    for (const change of changes) {
      const wasPresent = exists.get(change.entityId)!;
      if (change.kind === "delete") {
        if (wasPresent) {
          count--;
          exists.set(change.entityId, false);
        }
        if (initial.get(change.entityId))
          final.set(change.entityId, {
            kind: "delete",
            entityId: change.entityId,
          });
        else final.delete(change.entityId);
      } else {
        if (!wasPresent && ++count > maxRows)
          throw new ReplicaLimitError("Replica row limit exceeded");
        exists.set(change.entityId, true);
        final.set(change.entityId, {
          kind: "put",
          row: {
            entityId: change.entityId,
            revision: change.revision,
            state: change.state,
          },
        });
      }
    }
    await tx.writeRows(address, active.slot, [...final.values()]);
    return count;
  }
  for (const change of changes) {
    const existing = await tx.getRow(address, active.slot, change.entityId);
    if (change.kind === "delete") {
      if (existing) {
        await tx.deleteRow(address, active.slot, change.entityId);
        count--;
      }
    } else {
      if (!existing && ++count > maxRows)
        throw new ReplicaLimitError("Replica row limit exceeded");
      await tx.putRow(address, active.slot, {
        entityId: change.entityId,
        revision: change.revision,
        state: change.state,
      });
    }
  }
  return count;
}

export type ChangeResult =
  | {
      readonly kind: "applied";
      readonly position: ReplicaPosition;
      readonly applied: number;
      readonly duplicates: number;
    }
  | { readonly kind: "resync" };
export interface ReplicaStatus {
  readonly fence: ReplicaFence;
  readonly active: ActiveReplica | null;
  readonly staging: StagedReplica | null;
  readonly needsSnapshot: boolean;
}
export interface LocalReadToken extends ReplicaPosition {
  readonly slot: string;
}
export interface LocalPage {
  readonly token: LocalReadToken | null;
  readonly rows: readonly ReplicaRow[];
  readonly nextAfter?: string;
  readonly needsSnapshot: boolean;
}
export interface LocalReadOptions {
  readonly limit: number;
  readonly after?: string;
  readonly expected?: LocalReadToken;
}

/** Open only after verifying the current authenticated principal. Epoch fencing
 * prevents previously opened sessions from repopulating storage after logout. */
export class RowReplica {
  private readonly limits: Limits;
  constructor(
    private readonly storage: ReplicaStorage,
    limits: ReplicaLimits = {},
  ) {
    this.limits = limitsOf(limits);
  }
  async openPrincipal(principalId: string): Promise<ReplicaPrincipal> {
    const principal = stringOf(principalId, "principal");
    const epoch = await this.storage.transaction(async (tx) => {
      const existing = await tx.getPrincipalEpoch(principal);
      if (existing !== undefined) return existing;
      await tx.putPrincipalEpoch(principal, "1");
      return "1";
    });
    return new ReplicaPrincipal(this.storage, this.limits, principal, epoch);
  }
}

export class ReplicaPrincipal {
  constructor(
    private readonly storage: ReplicaStorage,
    private readonly limits: Limits,
    readonly principal: string,
    private readonly epoch: string,
  ) {}
  private async assertEpoch(tx: ReplicaTransaction): Promise<void> {
    if ((await tx.getPrincipalEpoch(this.principal)) !== this.epoch)
      throw new ReplicaSessionExpired("Principal session was revoked");
  }
  async logout(): Promise<void> {
    await this.storage.transaction(async (tx) => {
      await this.assertEpoch(tx);
      await tx.putPrincipalEpoch(this.principal, increment(this.epoch));
      await tx.clearPrincipalData(this.principal);
    });
  }
  async currentFence(bindingId: string): Promise<ReplicaFence | undefined> {
    const binding = stringOf(bindingId, "binding");
    return this.storage.transaction(async (tx) => {
      await this.assertEpoch(tx);
      return (await tx.getBinding({ principal: this.principal, binding }))
        ?.fence;
    });
  }
  async openBinding(
    bindingId: string,
    requestedFence: ReplicaFence,
  ): Promise<BindingReplica> {
    const binding = stringOf(bindingId, "binding"),
      fence = fenceOf(requestedFence),
      address = { principal: this.principal, binding };
    const incarnation = await this.storage.transaction(async (tx) => {
      await this.assertEpoch(tx);
      const existing = await tx.getBinding(address);
      if (existing) {
        if (!sameFence(existing.fence, fence))
          throw new ReplicaFenceError(
            "Binding fence changed; explicit rebind required",
          );
        return existing.incarnation;
      }
      await tx.putBinding({
        ...address,
        fence,
        incarnation: "1",
        lastSlot: "0",
        active: null,
        staging: null,
        needsSnapshot: true,
      });
      return "1";
    });
    return new BindingReplica(
      this.storage,
      this.limits,
      address,
      fence,
      this.epoch,
      incarnation,
    );
  }
}

export class BindingReplica {
  constructor(
    private readonly storage: ReplicaStorage,
    private readonly limits: Limits,
    private readonly address: ReplicaAddress,
    readonly fence: ReplicaFence,
    private readonly principalEpoch: string,
    private readonly incarnation: string,
  ) {}
  private async withBinding<T>(
    work: (tx: ReplicaTransaction, record: BindingRecord) => Promise<T>,
  ): Promise<T> {
    return this.storage.transaction(async (tx) => {
      if (
        (await tx.getPrincipalEpoch(this.address.principal)) !==
        this.principalEpoch
      )
        throw new ReplicaSessionExpired("Principal session was revoked");
      const record = await tx.getBinding(this.address);
      if (
        !record ||
        record.incarnation !== this.incarnation ||
        !sameFence(record.fence, this.fence)
      )
        throw new ReplicaFenceError("Binding generation or scope was revoked");
      return work(tx, record);
    });
  }
  /** Explicit compare-and-swap authority change (or same-fence purge). Previous
   * handles, including other tabs, become invalid; no old-generation data survives. */
  async rebind(nextFence: ReplicaFence): Promise<BindingReplica> {
    const fence = fenceOf(nextFence);
    const incarnation = await this.withBinding(async (tx, record) => {
      await tx.clearBindingRows(this.address);
      const incarnation = increment(record.incarnation);
      await tx.putBinding({
        ...record,
        fence,
        incarnation,
        active: null,
        staging: null,
        needsSnapshot: true,
      });
      return incarnation;
    });
    return new BindingReplica(
      this.storage,
      this.limits,
      this.address,
      fence,
      this.principalEpoch,
      incarnation,
    );
  }
  async status(): Promise<ReplicaStatus> {
    return this.withBinding(async (_tx, record) => ({
      fence: record.fence,
      active: record.active,
      staging: record.staging,
      needsSnapshot: record.needsSnapshot,
    }));
  }
  /** Ignore an obsolete transport reset if another connection already advanced the active cursor. */
  async requireSnapshot(expected?: ReplicaPosition): Promise<boolean> {
    return this.withBinding(async (tx, record) => {
      if (
        expected &&
        (!record.active || !samePosition(record.active.position, expected))
      )
        return false;
      if (record.staging) await tx.clearSlot(this.address, record.staging.slot);
      await tx.putBinding({ ...record, staging: null, needsSnapshot: true });
      return true;
    });
  }
  async beginSnapshot(raw: SnapshotPage): Promise<StagedReplica> {
    const page = snapshotOf(raw, this.limits);
    if (
      page.scope !== undefined &&
      !sameFence(
        { scope: page.scope, generation: page.generation! },
        this.fence,
      )
    )
      throw new ReplicaFenceError("Snapshot authority does not match binding");
    if (page.rows.length > this.limits.maxRows)
      throw new ReplicaLimitError("Replica row limit exceeded");
    return this.withBinding(async (tx, record) => {
      if (record.staging) await tx.clearSlot(this.address, record.staging.slot);
      const slot = increment(record.lastSlot);
      const base = positionOf(page);
      const staging: StagedReplica = {
        slot,
        base,
        position: base,
        snapshotId: page.snapshotId,
        nextAfter: page.nextAfter ?? null,
        pages: 1,
        rowCount: page.rows.length,
      };
      if (tx.writeRows)
        await tx.writeRows(
          this.address,
          slot,
          page.rows.map((row) => ({ kind: "put", row })),
        );
      else
        for (const row of page.rows) await tx.putRow(this.address, slot, row);
      await tx.putBinding({ ...record, lastSlot: slot, staging });
      return staging;
    });
  }
  private stage(record: BindingRecord, slot: string): StagedReplica {
    if (!record.staging || record.staging.slot !== slot)
      throw new ReplicaFenceError("Snapshot staging slot is no longer current");
    return record.staging;
  }
  async appendSnapshotPage(
    slot: string,
    requestedAfter: string,
    raw: SnapshotPage,
  ): Promise<StagedReplica> {
    const page = snapshotOf(raw, this.limits);
    if (
      page.scope !== undefined &&
      !sameFence(
        { scope: page.scope, generation: page.generation! },
        this.fence,
      )
    )
      throw new ReplicaFenceError("Snapshot authority does not match binding");
    stringOf(requestedAfter, "requested continuation");
    return this.withBinding(async (tx, record) => {
      const staged = this.stage(record, slot);
      if (
        staged.nextAfter === null ||
        staged.nextAfter !== requestedAfter ||
        staged.snapshotId !== page.snapshotId ||
        !samePosition(staged.base, page)
      )
        throw new ReplicaProtocolError(
          "Unexpected snapshot continuation or identity",
        );
      if (page.nextAfter === requestedAfter)
        throw new ReplicaProtocolError("Repeated snapshot continuation");
      if (
        staged.pages >= this.limits.maxPages ||
        staged.rowCount + page.rows.length > this.limits.maxRows
      )
        throw new ReplicaLimitError("Snapshot exceeds staging limits");
      if (tx.hasRows && tx.writeRows) {
        const present = await tx.hasRows(
          this.address,
          slot,
          page.rows.map((row) => row.entityId),
        );
        if (present.length !== page.rows.length)
          throw new ReplicaProtocolError(
            "Storage existence result length mismatch",
          );
        if (present.some(Boolean))
          throw new ReplicaProtocolError(
            "Repeated entity across snapshot pages",
          );
        await tx.writeRows(
          this.address,
          slot,
          page.rows.map((row) => ({ kind: "put", row })),
        );
      } else {
        for (const row of page.rows) {
          if (await tx.getRow(this.address, slot, row.entityId))
            throw new ReplicaProtocolError(
              "Repeated entity across snapshot pages",
            );
          await tx.putRow(this.address, slot, row);
        }
      }
      const staging = {
        ...staged,
        nextAfter: page.nextAfter ?? null,
        pages: staged.pages + 1,
        rowCount: staged.rowCount + page.rows.length,
      };
      await tx.putBinding({ ...record, staging });
      return staging;
    });
  }
  async applySnapshotChanges(
    slot: string,
    raw: readonly RowChange[],
  ): Promise<ChangeResult> {
    const changes = changesOf(raw, this.limits);
    return this.withBinding(async (tx, record) => {
      const staged = this.stage(record, slot);
      if (staged.nextAfter !== null)
        throw new ReplicaProtocolError("Snapshot is not yet complete");
      const plan = planChanges(staged.position, changes);
      if (!plan) {
        await tx.clearSlot(this.address, slot);
        await tx.putBinding({ ...record, staging: null, needsSnapshot: true });
        return { kind: "resync" };
      }
      const rowCount = await applyRows(
        tx,
        this.address,
        staged,
        plan.changes,
        this.limits.maxRows,
      );
      await tx.putBinding({
        ...record,
        staging: { ...staged, position: plan.position, rowCount },
      });
      return {
        kind: "applied",
        position: plan.position,
        applied: plan.changes.length,
        duplicates: plan.duplicates,
      };
    });
  }
  /** Caller supplies the verified server catch-up boundary, which may equal the
   * snapshot base if no changes are pending. Snapshot swap and cursor commit
   * are one transaction; a competing live update cannot make activation regress. */
  async activateSnapshot(
    slot: string,
    expected: ReplicaPosition,
  ): Promise<ReplicaPosition> {
    const target = positionOf(expected);
    return this.withBinding(async (tx, record) => {
      const staged = this.stage(record, slot);
      if (staged.nextAfter !== null || !samePosition(staged.position, target))
        throw new ReplicaProtocolError(
          "Staging has not reached activation boundary",
        );
      if (
        record.active &&
        (revisionOf(target.revision) <
          revisionOf(record.active.position.revision) ||
          (target.revision === record.active.position.revision &&
            target.cursor !== record.active.position.cursor))
      )
        throw new ReplicaProtocolError("Snapshot would regress active cursor");
      if (record.active) await tx.clearSlot(this.address, record.active.slot);
      await tx.putBinding({
        ...record,
        active: { slot, position: target, rowCount: staged.rowCount },
        staging: null,
        needsSnapshot: false,
      });
      return target;
    });
  }
  async applyLiveChanges(raw: readonly RowChange[]): Promise<ChangeResult> {
    const changes = changesOf(raw, this.limits);
    return this.withBinding(async (tx, record) => {
      if (!record.active || record.needsSnapshot) return { kind: "resync" };
      const plan = planChanges(record.active.position, changes);
      if (!plan) {
        if (record.staging)
          await tx.clearSlot(this.address, record.staging.slot);
        await tx.putBinding({ ...record, staging: null, needsSnapshot: true });
        return { kind: "resync" };
      }
      const rowCount = await applyRows(
        tx,
        this.address,
        record.active,
        plan.changes,
        this.limits.maxRows,
      );
      await tx.putBinding({
        ...record,
        active: { ...record.active, position: plan.position, rowCount },
      });
      return {
        kind: "applied",
        position: plan.position,
        applied: plan.changes.length,
        duplicates: plan.duplicates,
      };
    });
  }
  /** Local keyset pagination. A continuation must reuse its read token; if an
   * atomic update/replacement changed the local view, the reader restarts. */
  async readPage(options: LocalReadOptions): Promise<LocalPage> {
    if (
      !Number.isSafeInteger(options.limit) ||
      options.limit < 1 ||
      options.limit > this.limits.maxPageRows
    )
      throw new ReplicaLimitError("Invalid local page limit");
    if (options.after !== undefined) {
      stringOf(options.after, "read continuation");
      if (!options.expected)
        throw new ReplicaStaleReadError(
          "Continuation needs a local read token",
        );
    }
    return this.withBinding(async (tx, record) => {
      const active = record.active;
      const token = active ? { slot: active.slot, ...active.position } : null;
      if (
        options.expected &&
        (!token ||
          token.slot !== options.expected.slot ||
          !samePosition(token, options.expected))
      )
        throw new ReplicaStaleReadError("Local view changed during pagination");
      if (!active) return { token: null, rows: [], needsSnapshot: true };
      const rows = await tx.listRows(
        this.address,
        active.slot,
        options.after,
        options.limit + 1,
      );
      const more = rows.length > options.limit;
      const page = rows.slice(0, options.limit);
      return {
        token,
        rows: page,
        needsSnapshot: record.needsSnapshot,
        ...(more ? { nextAfter: page.at(-1)!.entityId } : {}),
      };
    });
  }
}
