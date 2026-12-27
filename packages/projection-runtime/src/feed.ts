import { createHash } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import type { Pool, PoolClient } from "pg";
import type { ProjectionIdentity } from "./index.js";

export interface FeedSnapshot {
  cursor: string;
  state: unknown;
}
export type FeedPage =
  | { type: "changes"; changes: FeedSnapshot[] }
  | { type: "resync" };
export interface SnapshotFeedReader {
  snapshot(scope: string): Promise<FeedSnapshot | undefined>;
  readAfter(scope: string, cursor: string, limit: number): Promise<FeedPage>;
}
function scopeHash(projection: string, scope: string): string {
  return createHash("sha256")
    .update(JSON.stringify([projection, scope]))
    .digest("hex");
}
function makeCursor(
  projection: string,
  scope: string,
  generation: string,
  revision: string,
): string {
  return `${scopeHash(projection, scope)}.${generation}.${revision}`;
}
function parseCursor(
  projection: string,
  scope: string,
  cursor: string,
): { generation: string; revision: bigint } | undefined {
  const match = /^([a-f0-9]{64})\.([a-f0-9-]{36})\.([1-9][0-9]{0,18})$/i.exec(
    cursor,
  );
  if (!match || match[1] !== scopeHash(projection, scope)) return;
  const revision = BigInt(match[3]!);
  if (revision > 9223372036854775807n) return;
  return { generation: match[2]!, revision };
}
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
function assertScope(scope: string): void {
  if (
    scope.length < 1 ||
    scope.length > 256 ||
    [...scope].some((character) => character.charCodeAt(0) < 32)
  )
    throw new Error("invalid feed scope");
}
/** Full replacement state, not a fragile patch. The callback must update and
 * read the scope model using this projection transaction client. Take the
 * per-scope lock BEFORE deriving state to serialize cross-partition writers. */
export async function updateProjectionSnapshot(
  client: PoolClient,
  identity: ProjectionIdentity,
  scope: string,
  updateModel: (client: PoolClient) => Promise<unknown>,
  retainedChanges = 100,
): Promise<string> {
  assertScope(scope);
  bounded(retainedChanges, 1, 10_000, "retainedChanges");
  const generation = await client.query<{ status: string }>(
    "SELECT status FROM projection_runtime.generations WHERE projection_name=$1 AND generation_id=$2 FOR SHARE",
    [identity.name, identity.generationId],
  );
  if (!["active", "building"].includes(generation.rows[0]?.status ?? ""))
    throw new Error("feed generation is unavailable or retired");
  await client.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [
    JSON.stringify([identity.name, identity.generationId, scope]),
  ]);
  const json = JSON.stringify(await updateModel(client));
  if (json === undefined || Buffer.byteLength(json) > 256 * 1024)
    throw new Error("feed snapshot must be JSON and at most 256 KiB");
  const { rows } = await client.query<{ revision: string }>(
    `INSERT INTO projection_runtime.feed_snapshots(projection_name,generation_id,scope_key,revision,state) VALUES ($1,$2,$3,1,$4::jsonb)
    ON CONFLICT(projection_name,generation_id,scope_key) DO UPDATE SET revision=feed_snapshots.revision+1,state=EXCLUDED.state RETURNING revision::text`,
    [identity.name, identity.generationId, scope, json],
  );
  const revision = rows[0]!.revision;
  await client.query(
    `INSERT INTO projection_runtime.feed_changes(projection_name,generation_id,scope_key,revision,state) VALUES ($1,$2,$3,$4,$5::jsonb)`,
    [identity.name, identity.generationId, scope, revision, json],
  );
  await client.query(
    `DELETE FROM projection_runtime.feed_changes WHERE projection_name=$1 AND generation_id=$2 AND scope_key=$3 AND revision <= $4::bigint-$5::int`,
    [identity.name, identity.generationId, scope, revision, retainedChanges],
  );
  return makeCursor(identity.name, scope, identity.generationId, revision);
}
/** Resolves the active generation in each consistent SQL statement. Generation
 * changes, expired retention, invalid/mismatched/ahead cursors trigger resync. */
export class PostgresSnapshotFeed implements SnapshotFeedReader {
  constructor(
    private readonly pool: Pool,
    private readonly projection: string,
  ) {}
  async snapshot(scope: string): Promise<FeedSnapshot | undefined> {
    assertScope(scope);
    const { rows } = await this.pool.query<{
      generation_id: string;
      revision: string;
      state: unknown;
    }>(
      `SELECT s.generation_id::text,s.revision::text,s.state FROM projection_runtime.feed_snapshots s JOIN projection_runtime.generations g USING(projection_name,generation_id) WHERE s.projection_name=$1 AND s.scope_key=$2 AND g.status='active'`,
      [this.projection, scope],
    );
    const row = rows[0];
    return (
      row && {
        cursor: makeCursor(
          this.projection,
          scope,
          row.generation_id,
          row.revision,
        ),
        state: row.state,
      }
    );
  }
  async readAfter(
    scope: string,
    cursor: string,
    limit: number,
  ): Promise<FeedPage> {
    assertScope(scope);
    bounded(limit, 1, 100, "page size");
    const parsed = parseCursor(this.projection, scope, cursor);
    if (!parsed) return { type: "resync" };
    const { rows } = await this.pool.query<{
      generation_id: string;
      latest: string;
      revision: string | null;
      state: unknown;
    }>(
      `SELECT s.generation_id::text,s.revision::text AS latest,c.revision::text,c.state FROM projection_runtime.feed_snapshots s JOIN projection_runtime.generations g USING(projection_name,generation_id)
    LEFT JOIN LATERAL (SELECT revision,state FROM projection_runtime.feed_changes WHERE projection_name=s.projection_name AND generation_id=s.generation_id AND scope_key=s.scope_key AND revision>$3::bigint ORDER BY revision LIMIT $4) c ON true
    WHERE s.projection_name=$1 AND s.scope_key=$2 AND g.status='active' ORDER BY c.revision`,
      [this.projection, scope, parsed.revision.toString(), limit],
    );
    const first = rows[0];
    if (
      !first ||
      first.generation_id !== parsed.generation ||
      parsed.revision > BigInt(first.latest)
    )
      return { type: "resync" };
    if (parsed.revision === BigInt(first.latest))
      return { type: "changes", changes: [] };
    const changes: FeedSnapshot[] = [];
    for (const row of rows) {
      if (
        row.revision === null ||
        BigInt(row.revision) !== parsed.revision + BigInt(changes.length) + 1n
      )
        return { type: "resync" };
      changes.push({
        cursor: makeCursor(
          this.projection,
          scope,
          row.generation_id,
          row.revision,
        ),
        state: row.state,
      });
    }
    return { type: "changes", changes };
  }
}

export interface FeedHttpOptions {
  /** Authenticate principal AND authorize the requested scope. Rechecked each poll. */
  authorize: (request: IncomingMessage, scope: string) => Promise<boolean>;
  maxClients?: number;
  pollMs?: number;
  pageSize?: number;
  /** Maximum wait for socket drain before closing a slow connection. */
  drainTimeoutMs?: number;
}
/** Node HTTP adapter, mounted at /snapshot and /stream. A client first fetches
 * a snapshot, then passes its cursor in the stream URL. Native EventSource
 * reconnects using Last-Event-ID. Slow clients disconnect rather than queue. */
export function createSnapshotFeedHandler(
  reader: SnapshotFeedReader,
  options: FeedHttpOptions,
): (req: IncomingMessage, res: ServerResponse) => Promise<void> {
  const maxClients = bounded(options.maxClients ?? 32, 1, 256, "maxClients");
  const pollMs = bounded(options.pollMs ?? 500, 50, 10_000, "pollMs");
  const pageSize = bounded(options.pageSize ?? 10, 1, 100, "pageSize");
  const drainTimeoutMs = bounded(
    options.drainTimeoutMs ?? 5000,
    50,
    30_000,
    "drainTimeoutMs",
  );
  let clients = 0;
  return async (req, res) => {
    let reserved = false;
    const write = async (frame: string): Promise<boolean> => {
      if (res.destroyed || res.writableEnded) return false;
      if (res.write(frame)) return true;
      return new Promise<boolean>((resolve) => {
        const finish = (ok: boolean) => {
          clearTimeout(timer);
          res.off("drain", onDrain);
          res.off("close", onClose);
          resolve(ok);
        };
        const onDrain = () => finish(true),
          onClose = () => finish(false);
        const timer = setTimeout(() => {
          finish(false);
          res.destroy();
        }, drainTimeoutMs);
        res.once("drain", onDrain);
        res.once("close", onClose);
        if (res.destroyed) onClose();
      });
    };
    const reply = (status: number, data: unknown) => {
      res.writeHead(status, {
        "content-type": "application/json",
        "cache-control": "no-store",
      });
      res.end(JSON.stringify(data));
    };
    try {
      const url = new URL(req.url ?? "/", "http://localhost");
      if (
        req.method !== "GET" ||
        !["/snapshot", "/stream"].includes(url.pathname)
      ) {
        reply(404, { error: "not_found" });
        return;
      }
      const scope = url.searchParams.get("scope") ?? "";
      try {
        assertScope(scope);
      } catch {
        reply(400, { error: "invalid_scope" });
        return;
      }
      if (!(await options.authorize(req, scope))) {
        reply(403, { error: "forbidden" });
        return;
      }
      if (url.pathname === "/snapshot") {
        const result = await reader.snapshot(scope);
        if (!result) {
          reply(404, { error: "not_found" });
          return;
        }
        reply(200, result);
        return;
      }
      if (clients >= maxClients) {
        reply(503, { error: "stream_capacity" });
        return;
      }
      clients++;
      reserved = true;
      const last = req.headers["last-event-id"];
      let cursor =
        (typeof last === "string" && last.length > 0
          ? last
          : url.searchParams.get("cursor")) ?? "";
      res.writeHead(200, {
        "content-type": "text/event-stream",
        "cache-control": "no-store, no-transform",
        "x-accel-buffering": "no",
      });
      res.flushHeaders();
      while (!res.destroyed && !res.writableEnded) {
        if (!(await options.authorize(req, scope))) {
          res.end();
          return;
        }
        const result = await reader.readAfter(scope, cursor, pageSize);
        if (res.destroyed || res.writableEnded) return;
        if (result.type === "resync") {
          res.end("event: resync\ndata: {}\n\n");
          return;
        }
        for (const change of result.changes) {
          if (
            !(await write(
              `id: ${change.cursor}\nevent: snapshot\ndata: ${JSON.stringify(change.state)}\n\n`,
            ))
          ) {
            res.destroy();
            return;
          }
          cursor = change.cursor;
        }
        if (!result.changes.length && !(await write(": heartbeat\n\n"))) {
          res.destroy();
          return;
        }
        await new Promise<void>((resolve) => {
          const done = () => {
            clearTimeout(timer);
            res.off("close", done);
            resolve();
          };
          const timer = setTimeout(done, pollMs);
          res.once("close", done);
          if (res.destroyed) done();
        });
      }
    } catch {
      if (!res.headersSent) reply(500, { error: "feed_unavailable" });
      else res.destroy();
    } finally {
      if (reserved) clients--;
    }
  };
}
