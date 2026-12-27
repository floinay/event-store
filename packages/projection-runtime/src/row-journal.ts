import { createHash, randomUUID } from "node:crypto";
import type { Pool, PoolClient } from "pg";
import type { ProjectionIdentity } from "./index.js";

export type RowMutation =
  | { entityId: string; kind: "upsert"; state: unknown }
  | { entityId: string; kind: "delete" };
export interface CollectionRow {
  entityId: string;
  revision: string;
  state: unknown;
}
export type RowChange = RowMutation & { revision: string; cursor: string };
export type RowChangePage =
  | { type: "changes"; changes: RowChange[] }
  | { type: "resync" };
export interface RowSnapshotPage {
  snapshotId: string;
  scope: string;
  generation: string;
  cursor: string;
  revision: string;
  rows: CollectionRow[];
  nextAfter?: string;
}
export interface RowSnapshotOptions {
  maxRows?: number;
  maxSnapshotBytes?: number;
  ttlMs?: number;
  maxSnapshots?: number;
}
export interface RowJournalPolicy {
  retainedChanges?: number;
  hardLimit?: number;
  /** Preserve per-row SQL by default; opt in to batched SQL after workload acceptance. */
  mutationStrategy?: "per-row" | "batched";
}
const rowBytes = 64 * 1024;
const maxPage = 50;
const maxMutations = 100;
function bounded(
  value: number,
  min: number,
  max: number,
  label: string,
): number {
  if (!Number.isSafeInteger(value) || value < min || value > max)
    throw new RangeError(`${label} must be ${min}..${max}`);
  return value;
}
function assertKey(value: string, label: string): void {
  if (
    typeof value !== "string" ||
    value.length < 1 ||
    value.length > 256 ||
    [...value].some((c) => c.charCodeAt(0) < 32)
  )
    throw new Error(`invalid ${label}`);
}
function bindingHash(name: string, scope: string): string {
  return createHash("sha256")
    .update(JSON.stringify(["rows", name, scope]))
    .digest("hex");
}
function makeCursor(
  name: string,
  scope: string,
  generation: string,
  revision: string,
): string {
  return `${bindingHash(name, scope)}.${generation}.${revision}`;
}
function parseCursor(
  name: string,
  scope: string,
  cursor: string,
): { generation: string; revision: bigint } | undefined {
  if (typeof cursor !== "string") return;
  const match =
    /^([a-f0-9]{64})\.([a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12})\.(0|[1-9][0-9]{0,18})$/.exec(
      cursor,
    );
  if (!match || match[1] !== bindingHash(name, scope)) return;
  const revision = BigInt(match[3]!);
  if (revision > 9223372036854775807n) return;
  return { generation: match[2]!, revision };
}
const bindingArgs = (identity: ProjectionIdentity, scope: string) =>
  [identity.name, identity.generationId, scope] as const;
function journalPolicy(policy: RowJournalPolicy): {
  retainedChanges: number;
  hardLimit: number;
} {
  const retainedChanges = bounded(
    policy.retainedChanges ?? 1000,
    1,
    100_000,
    "retainedChanges",
  );
  return {
    retainedChanges,
    hardLimit: bounded(
      policy.hardLimit ?? Math.max(4 * retainedChanges, 1000),
      retainedChanges,
      1_000_000,
      "hardLimit",
    ),
  };
}
/** Fence generation first, then serialize writers and snapshot creation for
 * the same binding. The callback derives incremental updates under this lock. */
async function lockBinding(
  client: PoolClient,
  identity: ProjectionIdentity,
  scope: string,
  activeOnly = false,
): Promise<void> {
  assertKey(scope, "scope");
  const generation = await client.query<{ status: string }>(
    "SELECT status FROM projection_runtime.generations WHERE projection_name=$1 AND generation_id=$2 FOR SHARE",
    [identity.name, identity.generationId],
  );
  if (
    !(activeOnly ? ["active"] : ["active", "building"]).includes(
      generation.rows[0]?.status ?? "",
    )
  )
    throw new Error("row collection generation unavailable");
  await client.query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", [
    JSON.stringify(["rows", ...bindingArgs(identity, scope)]),
  ]);
  await client.query(
    "INSERT INTO projection_runtime.row_heads(projection_name,generation_id,scope_key) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
    [...bindingArgs(identity, scope)],
  );
}
/** Expire stale snapshot leases, pin retained changes for current leases, and
 * advance the durable floor only across a bounded contiguous deleted prefix.
 * High write volume invalidates leases older than the hard revision limit. */
async function pruneLocked(
  client: PoolClient,
  identity: ProjectionIdentity,
  scope: string,
  revision: string,
  policy: RowJournalPolicy,
): Promise<void> {
  const { retainedChanges, hardLimit } = journalPolicy(policy);
  const args = [...bindingArgs(identity, scope), revision, hardLimit];
  await client.query(
    `DELETE FROM projection_runtime.row_snapshots WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3 AND (expires_at<=clock_timestamp() OR revision<$4::bigint-$5::bigint)`,
    args,
  );
  const { rows } = await client.query<{ floor: string }>(
    `SELECT LEAST(GREATEST($4::bigint-$5::bigint,0),COALESCE(MIN(revision),$4::bigint))::text AS floor FROM projection_runtime.row_snapshots WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3`,
    [...bindingArgs(identity, scope), revision, retainedChanges],
  );
  // Journal deletions and floor update share this transaction. The bounded
  // chunk avoids turning expiry of a busy snapshot into one huge DELETE.
  await client.query(
    `WITH doomed AS (SELECT revision FROM projection_runtime.row_journal WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3 AND revision<=$4::bigint ORDER BY revision LIMIT 1000), removed AS (DELETE FROM projection_runtime.row_journal j USING doomed d WHERE j.projection_name=$1 AND j.generation_id=$2 AND j.scope_key=$3 AND j.revision=d.revision RETURNING j.revision) UPDATE projection_runtime.row_heads SET floor=GREATEST(floor,COALESCE((SELECT MAX(revision) FROM removed),floor)) WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3 AND EXISTS (SELECT 1 FROM removed)`,
    [...bindingArgs(identity, scope), rows[0]!.floor],
  );
}
/** One call belongs inside the projection transaction. The callback may query
 * or modify the model with the provided client and returns only changed rows.
 * An empty mutation list initializes an empty collection without advancing it. */
export async function updateProjectionRows(
  client: PoolClient,
  identity: ProjectionIdentity,
  scope: string,
  mutate: (client: PoolClient) => Promise<readonly RowMutation[]>,
  policy: RowJournalPolicy = {},
): Promise<string> {
  journalPolicy(policy);
  const strategy = policy.mutationStrategy ?? "per-row";
  if (strategy !== "per-row" && strategy !== "batched")
    throw new TypeError("mutationStrategy must be per-row or batched");
  await lockBinding(client, identity, scope);
  const mutations = await mutate(client);
  if (mutations.length > maxMutations)
    throw new RangeError(`at most ${maxMutations} row mutations per call`);
  const seen = new Set<string>();
  const checked = mutations.map((mutation) => {
    assertKey(mutation.entityId, "entityId");
    if (seen.has(mutation.entityId))
      throw new Error("duplicate entity in one mutation batch");
    seen.add(mutation.entityId);
    if (mutation.kind === "delete") return { ...mutation, json: null };
    if (mutation.kind !== "upsert") throw new Error("invalid row mutation");
    const json = JSON.stringify(mutation.state);
    if (json === undefined || Buffer.byteLength(json) > rowBytes)
      throw new Error("row state must be JSON and at most 64 KiB");
    return { ...mutation, json };
  });
  const binding = [...bindingArgs(identity, scope)];
  const { rows } = await client.query<{ revision: string }>(
    checked.length === 0
      ? "SELECT revision::text FROM projection_runtime.row_heads WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3"
      : "UPDATE projection_runtime.row_heads SET revision=revision+$4::int WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3 RETURNING revision::text",
    checked.length === 0 ? binding : [...binding, checked.length],
  );
  const latest = rows[0]!.revision;
  if (strategy === "per-row") {
    // Preserve the prior default SQL path. Batched SQL reduces client round
    // trips but can cost more database CPU on some workload shapes.
    const start = BigInt(latest) - BigInt(checked.length);
    for (const [index, mutation] of checked.entries()) {
      const revision = (start + BigInt(index) + 1n).toString();
      const args = [...binding, mutation.entityId];
      if (mutation.kind === "upsert")
        await client.query(
          `INSERT INTO projection_runtime.row_values(projection_name,generation_id,scope_key,entity_id,revision,state) VALUES ($1,$2,$3,$4,$5,$6::jsonb) ON CONFLICT(projection_name,generation_id,scope_key,entity_id) DO UPDATE SET revision=EXCLUDED.revision,state=EXCLUDED.state`,
          [...args, revision, mutation.json],
        );
      else
        await client.query(
          "DELETE FROM projection_runtime.row_values WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3 AND entity_id=$4",
          args,
        );
      await client.query(
        `INSERT INTO projection_runtime.row_journal(projection_name,generation_id,scope_key,entity_id,revision,kind,state) VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb)`,
        [...args, revision, mutation.kind, mutation.json],
      );
    }
  } else if (checked.length === 1) {
    const mutation = checked[0]!;
    // Fast path for the common single-row projection: keep one SQL round
    // trip without serializing/parsing a JSON mutation array.
    const changeSql =
      mutation.kind === "upsert"
        ? `INSERT INTO projection_runtime.row_values(projection_name,generation_id,scope_key,entity_id,revision,state) VALUES ($1,$2,$3,$4,$5,$7::jsonb) ON CONFLICT(projection_name,generation_id,scope_key,entity_id) DO UPDATE SET revision=EXCLUDED.revision,state=EXCLUDED.state RETURNING 1`
        : `DELETE FROM projection_runtime.row_values WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3 AND entity_id=$4 RETURNING 1`;
    const written = await client.query(
      `WITH changed AS (${changeSql}) INSERT INTO projection_runtime.row_journal(projection_name,generation_id,scope_key,entity_id,revision,kind,state) VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb)`,
      [...binding, mutation.entityId, latest, mutation.kind, mutation.json],
    );
    if (written.rowCount !== 1)
      throw new Error("incomplete row journal mutation");
  } else if (checked.length !== 0) {
    const start = (BigInt(latest) - BigInt(checked.length)).toString();
    // A binding is locked and entity IDs in this batch are unique. The
    // upserts/deletes below therefore touch disjoint keys. Ordinality fixes
    // the journal revision order independently of the database's write order.
    // Pass already-validated JSON as text: JSON null (upsert state) must not
    // become SQL NULL, which is reserved for a tombstone.
    const payload = JSON.stringify(
      checked.map(({ entityId, kind, json }) => ({ entityId, kind, json })),
    );
    const written = await client.query(
      `WITH incoming AS MATERIALIZED (
        SELECT item->>'entityId' AS entity_id,item->>'kind' AS kind,
          (item->>'json')::jsonb AS state,$4::bigint+ordinality AS revision
        FROM jsonb_array_elements($5::jsonb) WITH ORDINALITY AS entries(item,ordinality)
      ), upserted AS (
        INSERT INTO projection_runtime.row_values(projection_name,generation_id,scope_key,entity_id,revision,state)
        SELECT $1,$2,$3,entity_id,revision,state FROM incoming WHERE kind='upsert'
        ON CONFLICT(projection_name,generation_id,scope_key,entity_id)
        DO UPDATE SET revision=EXCLUDED.revision,state=EXCLUDED.state RETURNING 1
      ), deleted AS (
        DELETE FROM projection_runtime.row_values v USING incoming i
        WHERE v.projection_name=$1 AND v.generation_id=$2 AND v.scope_key=$3
          AND v.entity_id=i.entity_id AND i.kind='delete' RETURNING 1
      ) INSERT INTO projection_runtime.row_journal(projection_name,generation_id,scope_key,entity_id,revision,kind,state)
        SELECT $1,$2,$3,entity_id,revision,kind,state FROM incoming`,
      [...binding, start, payload],
    );
    if (written.rowCount !== checked.length)
      throw new Error("incomplete row journal mutation batch");
  }
  await pruneLocked(client, identity, scope, latest, policy);
  return makeCursor(identity.name, scope, identity.generationId, latest);
}
/** Scheduled maintenance can expire abandoned snapshot leases and prune another
 * bounded journal prefix, including during idle periods. Caller supplies a
 * transaction and authorized generation/scope. */
export async function pruneProjectionRowJournal(
  client: PoolClient,
  identity: ProjectionIdentity,
  scope: string,
  policy: RowJournalPolicy = {},
): Promise<{ revision: string; floor: string }> {
  journalPolicy(policy);
  await lockBinding(client, identity, scope);
  const args = [...bindingArgs(identity, scope)];
  const head = await client.query<{ revision: string }>(
    "SELECT revision::text FROM projection_runtime.row_heads WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3",
    args,
  );
  await pruneLocked(client, identity, scope, head.rows[0]!.revision, policy);
  const result = await client.query<{ revision: string; floor: string }>(
    "SELECT revision::text,floor::text FROM projection_runtime.row_heads WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3",
    args,
  );
  return result.rows[0]!;
}
export interface RowCollectionReader {
  releaseSnapshot?(scope: string, snapshotId: string): Promise<boolean>;
  readAfter(
    scope: string,
    cursor: string,
    limit: number,
  ): Promise<RowChangePage>;
  createSnapshot(
    scope: string,
    options?: RowSnapshotOptions,
    limit?: number,
  ): Promise<RowSnapshotPage | undefined>;
  readSnapshotPage(
    scope: string,
    snapshotId: string,
    after: string | undefined,
    limit: number,
  ): Promise<RowSnapshotPage | undefined>;
}
export class PostgresRowCollection implements RowCollectionReader {
  constructor(
    private readonly pool: Pool,
    private readonly projection: string,
  ) {}
  /** Stable bounded materialized snapshot. Scope lock prevents writes during
   * copy; leases retain the necessary journal until expiry/hard retention. */
  async createSnapshot(
    scope: string,
    options: RowSnapshotOptions = {},
    limit = 50,
  ): Promise<RowSnapshotPage | undefined> {
    assertKey(scope, "scope");
    const size = bounded(limit, 1, maxPage, "page size"),
      maxRows = bounded(options.maxRows ?? 10_000, 1, 100_000, "maxRows"),
      maxSnapshotBytes = bounded(
        options.maxSnapshotBytes ?? 64 * 1024 * 1024,
        rowBytes,
        256 * 1024 * 1024,
        "maxSnapshotBytes",
      ),
      ttlMs = bounded(options.ttlMs ?? 300_000, 1000, 900_000, "ttlMs"),
      maxSnapshots = bounded(options.maxSnapshots ?? 4, 1, 16, "maxSnapshots");
    const client = await this.pool.connect();
    let id: string | undefined;
    try {
      await client.query("BEGIN");
      await client.query(
        "SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s'",
      );
      const { rows: generation } = await client.query<{
        generation_id: string;
      }>(
        "SELECT generation_id::text FROM projection_runtime.generations WHERE projection_name=$1 AND status='active' FOR SHARE",
        [this.projection],
      );
      if (!generation[0]) {
        await client.query("ROLLBACK");
        return;
      }
      const identity = {
        name: this.projection,
        generationId: generation[0].generation_id,
      };
      await lockBinding(client, identity, scope, true);
      const args = [...bindingArgs(identity, scope)];
      await client.query(
        "DELETE FROM projection_runtime.row_snapshots WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3 AND expires_at<=clock_timestamp()",
        args,
      );
      const count = await client.query<{ count: number }>(
        "SELECT count(*)::int AS count FROM projection_runtime.row_snapshots WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3",
        args,
      );
      if (count.rows[0]!.count >= maxSnapshots)
        throw new Error("snapshot capacity reached");
      const rowCount = await client.query<{ count: number; bytes: string }>(
        "SELECT count(*)::int AS count,COALESCE(sum(octet_length(state::text)),0)::text AS bytes FROM (SELECT state FROM projection_runtime.row_values WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3 LIMIT $4) bounded",
        [...args, maxRows + 1],
      );
      if (rowCount.rows[0]!.count > maxRows)
        throw new Error("collection exceeds maximum snapshot rows");
      if (BigInt(rowCount.rows[0]!.bytes) > BigInt(maxSnapshotBytes))
        throw new Error("collection exceeds maximum snapshot bytes");
      id = randomUUID();
      await client.query(
        `INSERT INTO projection_runtime.row_snapshots(snapshot_id,projection_name,generation_id,scope_key,revision,expires_at) SELECT $4,projection_name,generation_id,scope_key,revision,clock_timestamp()+$5::int*interval '1 millisecond' FROM projection_runtime.row_heads WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3`,
        [...args, id, ttlMs],
      );
      await client.query(
        `INSERT INTO projection_runtime.row_snapshot_values(snapshot_id,entity_id,revision,state) SELECT $4,entity_id,revision,state FROM projection_runtime.row_values WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3`,
        [...args, id],
      );
      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK").catch(() => undefined);
      throw error;
    } finally {
      client.release();
    }
    return this.readSnapshotPage(scope, id!, undefined, size);
  }
  /** Release a completed or abandoned lease after the client no longer needs
   * its pinned change prefix. Scope authorization is the caller's contract. */
  async releaseSnapshot(scope: string, snapshotId: string): Promise<boolean> {
    assertKey(scope, "scope");
    if (
      !/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(
        snapshotId,
      )
    )
      return false;
    const result = await this.pool.query(
      "DELETE FROM projection_runtime.row_snapshots WHERE snapshot_id=$1 AND projection_name=$2 AND scope_key=$3",
      [snapshotId, this.projection, scope],
    );
    return result.rowCount === 1;
  }
  async readSnapshotPage(
    scope: string,
    snapshotId: string,
    after: string | undefined,
    limit: number,
  ): Promise<RowSnapshotPage | undefined> {
    assertKey(scope, "scope");
    if (after !== undefined) assertKey(after, "after");
    bounded(limit, 1, maxPage, "page size");
    if (
      !/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(
        snapshotId,
      )
    )
      return;
    const result = await this.pool.query<{
      generation_id: string;
      head: string;
      entity_id: string | null;
      revision: string | null;
      state: unknown;
    }>(
      `SELECT s.generation_id::text,s.revision::text AS head,r.entity_id,r.revision::text,r.state FROM projection_runtime.row_snapshots s JOIN projection_runtime.generations g USING(projection_name,generation_id) LEFT JOIN LATERAL(SELECT entity_id,revision,state FROM projection_runtime.row_snapshot_values WHERE snapshot_id=s.snapshot_id AND ($4::text IS NULL OR entity_id>$4::text COLLATE "C") ORDER BY entity_id LIMIT $5) r ON true WHERE s.snapshot_id=$1 AND s.projection_name=$2 AND s.scope_key=$3 AND g.status='active' AND s.expires_at>clock_timestamp() ORDER BY r.entity_id`,
      [snapshotId, this.projection, scope, after ?? null, limit + 1],
    );
    const first = result.rows[0];
    if (!first) return;
    const rows = result.rows
      .filter(
        (row): row is typeof row & { entity_id: string; revision: string } =>
          row.entity_id !== null && row.revision !== null,
      )
      .slice(0, limit)
      .map((row) => ({
        entityId: row.entity_id,
        revision: row.revision,
        state: row.state,
      }));
    return {
      snapshotId,
      scope,
      generation: first.generation_id,
      cursor: makeCursor(
        this.projection,
        scope,
        first.generation_id,
        first.head,
      ),
      revision: first.head,
      rows,
      ...(result.rows.length > limit
        ? { nextAfter: rows.at(-1)!.entityId }
        : {}),
    };
  }
  async readAfter(
    scope: string,
    cursor: string,
    limit: number,
  ): Promise<RowChangePage> {
    assertKey(scope, "scope");
    bounded(limit, 1, maxPage, "page size");
    const parsed = parseCursor(this.projection, scope, cursor);
    if (!parsed) return { type: "resync" };
    const { rows } = await this.pool.query<{
      generation_id: string;
      head: string;
      floor: string;
      entity_id: string | null;
      revision: string | null;
      kind: "upsert" | "delete" | null;
      state: unknown;
    }>(
      `SELECT h.generation_id::text,h.revision::text AS head,h.floor::text,c.entity_id,c.revision::text,c.kind,c.state FROM projection_runtime.row_heads h JOIN projection_runtime.generations g USING(projection_name,generation_id) LEFT JOIN LATERAL(SELECT entity_id,revision,kind,state FROM projection_runtime.row_journal WHERE projection_name=h.projection_name AND generation_id=h.generation_id AND scope_key=h.scope_key AND revision>$3::bigint ORDER BY revision LIMIT $4) c ON true WHERE h.projection_name=$1 AND h.scope_key=$2 AND g.status='active' ORDER BY c.revision`,
      [this.projection, scope, parsed.revision.toString(), limit],
    );
    const first = rows[0];
    if (
      !first ||
      first.generation_id !== parsed.generation ||
      parsed.revision < BigInt(first.floor) ||
      parsed.revision > BigInt(first.head)
    )
      return { type: "resync" };
    if (parsed.revision === BigInt(first.head))
      return { type: "changes", changes: [] };
    const changes: RowChange[] = [];
    for (const row of rows) {
      if (
        row.revision === null ||
        row.entity_id === null ||
        row.kind === null ||
        BigInt(row.revision) !== parsed.revision + BigInt(changes.length) + 1n
      )
        return { type: "resync" };
      const base = {
        entityId: row.entity_id,
        revision: row.revision,
        cursor: makeCursor(
          this.projection,
          scope,
          row.generation_id,
          row.revision,
        ),
      };
      changes.push(
        row.kind === "delete"
          ? { ...base, kind: "delete" }
          : { ...base, kind: "upsert", state: row.state },
      );
    }
    return { type: "changes", changes };
  }
}
