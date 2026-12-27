import type { IncomingMessage, ServerResponse } from "node:http";
import type { RowCollectionReader, RowSnapshotOptions } from "./row-journal.js";

interface Subscription {
  id: string;
  scope: string;
  cursor: string;
}
export interface RowHttpOptions {
  authorize: (request: IncomingMessage, scope: string) => Promise<boolean>;
  maxClients?: number;
  maxSubscriptions?: number;
  pageSize?: number;
  pollMs?: number;
  drainTimeoutMs?: number;
  snapshot?: RowSnapshotOptions;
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
function key(value: unknown): value is string {
  return (
    typeof value === "string" &&
    value.length > 0 &&
    value.length <= 256 &&
    [...value].every((c) => c.charCodeAt(0) >= 32)
  );
}
class InputError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}
async function jsonBody(req: IncomingMessage): Promise<unknown> {
  if (!req.headers["content-type"]?.startsWith("application/json"))
    throw new InputError(415, "json_required");
  const maxBytes = 32 * 1024;
  const length = Number(req.headers["content-length"] ?? 0);
  if (length > maxBytes) {
    req.resume();
    throw new InputError(413, "request_too_large");
  }
  const chunks: Buffer[] = [];
  let bytes = 0;
  for await (const chunk of req) {
    const data = Buffer.from(chunk);
    bytes += data.length;
    if (bytes > maxBytes) {
      req.resume();
      throw new InputError(413, "request_too_large");
    }
    chunks.push(data);
  }
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8"));
  } catch {
    throw new InputError(400, "invalid_json");
  }
}
function subscriptions(value: unknown, max: number): Subscription[] {
  if (
    typeof value !== "object" ||
    value === null ||
    !("subscriptions" in value) ||
    !Array.isArray(value.subscriptions) ||
    value.subscriptions.length < 1 ||
    value.subscriptions.length > max
  )
    throw new InputError(400, "invalid_subscriptions");
  const ids = new Set<string>(),
    scopes = new Set<string>();
  return value.subscriptions.map((item: unknown) => {
    if (
      typeof item !== "object" ||
      item === null ||
      !("id" in item) ||
      !("scope" in item) ||
      !("cursor" in item) ||
      !key(item.id) ||
      !key(item.scope) ||
      typeof item.cursor !== "string" ||
      item.cursor.length > 256 ||
      ids.has(item.id) ||
      scopes.has(item.scope)
    )
      throw new InputError(400, "invalid_subscription");
    ids.add(item.id);
    scopes.add(item.scope);
    return { id: item.id, scope: item.scope, cursor: item.cursor };
  });
}
function sleepUntilClose(res: ServerResponse, ms: number): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      clearTimeout(timer);
      res.off("close", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    res.once("close", done);
    if (res.destroyed || res.writableEnded) done();
  });
}
/** Bounded socket drain. Never queue unbounded frames for a slow reader. */
async function writeFrame(
  res: ServerResponse,
  frame: string,
  timeout: number,
): Promise<boolean> {
  if (res.destroyed || res.writableEnded) return false;
  if (res.write(frame)) return true;
  return new Promise((resolve) => {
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
    }, timeout);
    res.once("drain", onDrain);
    res.once("close", onClose);
    if (res.destroyed) onClose();
  });
}
/** Mount this handler at one collection namespace. POST /row-snapshots creates
 * a stable lease, GET /row-snapshots?id&scope&after reads the next page, and
 * POST /row-stream consumes a bounded membership of independent scopes.
 * Each reconnect sends each subscription's own last cursor in its body.
 * There is intentionally no global SSE Last-Event-ID for a multiplexed stream. */
export function createRowCollectionHandler(
  reader: RowCollectionReader,
  options: RowHttpOptions,
): (req: IncomingMessage, res: ServerResponse) => Promise<void> {
  const maxClients = bounded(options.maxClients ?? 32, 1, 256, "maxClients"),
    maxSubscriptions = bounded(
      options.maxSubscriptions ?? 16,
      1,
      64,
      "maxSubscriptions",
    ),
    pageSize = bounded(options.pageSize ?? 20, 1, 50, "pageSize"),
    pollMs = bounded(options.pollMs ?? 500, 50, 10_000, "pollMs"),
    drain = bounded(
      options.drainTimeoutMs ?? 5000,
      50,
      30_000,
      "drainTimeoutMs",
    );
  let streams = 0;
  return async (req, res) => {
    let reserved = false;
    const reply = (status: number, data: unknown) => {
      res.writeHead(status, {
        "content-type": "application/json",
        "cache-control": "no-store",
      });
      res.end(JSON.stringify(data));
    };
    try {
      const url = new URL(req.url ?? "/", "http://localhost");
      if (req.method === "POST" && url.pathname === "/row-snapshots") {
        const body = await jsonBody(req);
        if (
          typeof body !== "object" ||
          body === null ||
          !("scope" in body) ||
          !key(body.scope)
        )
          throw new InputError(400, "invalid_scope");
        if (!(await options.authorize(req, body.scope))) {
          reply(403, { error: "forbidden" });
          return;
        }
        const page = await reader.createSnapshot(
          body.scope,
          options.snapshot,
          pageSize,
        );
        reply(page ? 200 : 409, page ?? { error: "resync" });
        return;
      }
      if (req.method === "DELETE" && url.pathname === "/row-snapshots") {
        const scope = url.searchParams.get("scope"),
          id = url.searchParams.get("id");
        if (!key(scope) || !key(id))
          throw new InputError(400, "invalid_snapshot_request");
        if (!(await options.authorize(req, scope))) {
          reply(403, { error: "forbidden" });
          return;
        }
        if (!reader.releaseSnapshot) {
          reply(405, { error: "release_unsupported" });
          return;
        }
        await reader.releaseSnapshot(scope, id);
        res.writeHead(204, { "cache-control": "no-store" });
        res.end();
        return;
      }
      if (req.method === "GET" && url.pathname === "/row-snapshots") {
        const scope = url.searchParams.get("scope"),
          id = url.searchParams.get("id"),
          after = url.searchParams.get("after") ?? undefined;
        if (!key(scope) || !key(id) || (after !== undefined && !key(after)))
          throw new InputError(400, "invalid_snapshot_request");
        if (!(await options.authorize(req, scope))) {
          reply(403, { error: "forbidden" });
          return;
        }
        const page = await reader.readSnapshotPage(scope, id, after, pageSize);
        reply(page ? 200 : 409, page ?? { error: "resync" });
        return;
      }
      if (req.method !== "POST" || url.pathname !== "/row-stream") {
        reply(404, { error: "not_found" });
        return;
      }
      const membership = subscriptions(await jsonBody(req), maxSubscriptions);
      for (const item of membership)
        if (!(await options.authorize(req, item.scope))) {
          reply(403, { error: "forbidden" });
          return;
        }
      if (streams >= maxClients) {
        reply(503, { error: "stream_capacity" });
        return;
      }
      streams++;
      reserved = true;
      res.writeHead(200, {
        "content-type": "text/event-stream",
        "cache-control": "no-store, no-transform",
        "x-accel-buffering": "no",
      });
      res.flushHeaders();
      const active = new Map(membership.map((item) => [item.id, item]));
      while (active.size && !res.destroyed && !res.writableEnded) {
        let emitted = false;
        // One page per binding per round, serial database reads and socket drain.
        // No single busy binding may monopolize a grouped stream.
        for (const item of active.values()) {
          if (res.destroyed || res.writableEnded) return;
          if (!(await options.authorize(req, item.scope))) {
            if (
              !(await writeFrame(
                res,
                `event: denied\ndata: ${JSON.stringify({ subscriptionId: item.id })}\n\n`,
                drain,
              ))
            )
              return;
            active.delete(item.id);
            emitted = true;
            continue;
          }
          const page = await reader.readAfter(
            item.scope,
            item.cursor,
            pageSize,
          );
          if (page.type === "resync") {
            if (
              !(await writeFrame(
                res,
                `event: resync\ndata: ${JSON.stringify({ subscriptionId: item.id })}\n\n`,
                drain,
              ))
            )
              return;
            active.delete(item.id);
            emitted = true;
            continue;
          }
          if (page.changes.length) {
            const cursor = page.changes.at(-1)!.cursor;
            if (
              !(await writeFrame(
                res,
                `event: changes\ndata: ${JSON.stringify({ subscriptionId: item.id, cursor, changes: page.changes })}\n\n`,
                drain,
              ))
            )
              return;
            item.cursor = cursor;
            emitted = true;
          }
        }
        if (!active.size) {
          res.end();
          return;
        }
        if (!emitted && !(await writeFrame(res, ": heartbeat\n\n", drain)))
          return;
        await sleepUntilClose(res, pollMs);
      }
    } catch (error) {
      if (!res.headersSent) {
        if (error instanceof InputError)
          reply(error.status, { error: error.message });
        else reply(500, { error: "row_feed_unavailable" });
      } else res.destroy();
    } finally {
      if (reserved) streams--;
    }
  };
}
