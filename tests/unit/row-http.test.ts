import { createServer } from "node:http";
import { once } from "node:events";
import { describe, expect, it } from "vitest";
import {
  createRowCollectionHandler,
  type RowCollectionReader,
  type RowChange,
} from "@event-store/projection-runtime";
function change(scope: string, revision: number): RowChange {
  return {
    kind: "upsert",
    entityId: `${scope}-row`,
    state: { revision },
    revision: String(revision),
    cursor: `${scope}-${revision}`,
  };
}
describe("grouped row SSE HTTP contract", () => {
  it("authorizes each scope, rejects duplicate membership, resumes independently, resets only one binding and bounds active streams", async () => {
    let revoke = false;
    const calls: Array<[string, string]> = [];
    const reader: RowCollectionReader = {
      createSnapshot: async (scope) => ({
        snapshotId: "snap",
        scope,
        generation: "generation-a",
        cursor: `${scope}-0`,
        revision: "0",
        rows: [],
        nextAfter: "a",
      }),
      readSnapshotPage: async (scope, id, after) =>
        id === "snap" && after === "a"
          ? {
              snapshotId: "snap",
              scope,
              generation: "generation-a",
              cursor: "a-0",
              revision: "0",
              rows: [],
            }
          : undefined,
      readAfter: async (scope, cursor) => {
        calls.push([scope, cursor]);
        if (cursor === "expired") return { type: "resync" };
        if (cursor === `${scope}-0`)
          return { type: "changes", changes: [change(scope, 1)] };
        return { type: "changes", changes: [] };
      },
    };
    const server = createServer((req, res) => void handler(req, res));
    const handler = createRowCollectionHandler(reader, {
      authorize: async (req, scope) =>
        req.headers.authorization === "Bearer test" &&
        scope !== "denied" &&
        !(revoke && scope === "a"),
      pollMs: 50,
      maxClients: 1,
      maxSubscriptions: 2,
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("no address");
    const base = `http://127.0.0.1:${address.port}`;
    const headers = {
      authorization: "Bearer test",
      "content-type": "application/json",
    };
    const abort = new AbortController();
    const post = (path: string, body: unknown, signal?: AbortSignal) =>
      fetch(`${base}${path}`, {
        method: "POST",
        headers,
        body: JSON.stringify(body),
        ...(signal ? { signal } : {}),
      });
    try {
      expect((await post("/row-snapshots", { scope: "denied" })).status).toBe(
        403,
      );
      expect(
        await (await post("/row-snapshots", { scope: "a" })).json(),
      ).toMatchObject({ snapshotId: "snap", cursor: "a-0" });
      expect(
        await (
          await fetch(`${base}/row-snapshots?id=snap&scope=a&after=a`, {
            headers,
          })
        ).json(),
      ).toMatchObject({ snapshotId: "snap", rows: [] });
      expect(
        (
          await post("/row-stream", {
            subscriptions: [
              { id: "same", scope: "a", cursor: "a-0" },
              { id: "same", scope: "b", cursor: "b-0" },
            ],
          })
        ).status,
      ).toBe(400);
      expect(
        (
          await post("/row-stream", {
            subscriptions: [
              { id: "x", scope: "a", cursor: "a-0" },
              { id: "y", scope: "denied", cursor: "b-0" },
            ],
          })
        ).status,
      ).toBe(403);
      const stream = await post(
        "/row-stream",
        {
          subscriptions: [
            { id: "x", scope: "a", cursor: "a-0" },
            { id: "y", scope: "b", cursor: "expired" },
          ],
        },
        abort.signal,
      );
      expect(stream.headers.get("content-type")).toContain("text/event-stream");
      const s = stream.body!.getReader();
      let frame = "";
      while (!frame.includes('"subscriptionId":"y"')) {
        const chunk = await s.read();
        if (chunk.done) throw new Error("stream ended");
        frame += new TextDecoder().decode(chunk.value);
      }
      expect(frame).toContain(
        'event: changes\ndata: {"subscriptionId":"x","cursor":"a-1"',
      );
      expect(frame).toContain('event: resync\ndata: {"subscriptionId":"y"}');
      expect(calls).toContainEqual(["a", "a-0"]);
      expect(calls).toContainEqual(["b", "expired"]);
      expect(
        (
          await post("/row-stream", {
            subscriptions: [{ id: "x", scope: "a", cursor: "a-1" }],
          })
        ).status,
      ).toBe(503);
      revoke = true;
      while (!frame.includes("event: denied")) {
        const chunk = await s.read();
        if (chunk.done) break;
        frame += new TextDecoder().decode(chunk.value);
      }
      expect(frame).toContain('event: denied\ndata: {"subscriptionId":"x"}');
      expect((await s.read()).done).toBe(true);
      revoke = false;
      const restarted = await post(
        "/row-stream",
        { subscriptions: [{ id: "x", scope: "a", cursor: "a-1" }] },
        abort.signal,
      );
      expect(restarted.status).toBe(200);
      const resumed = await restarted.body!.getReader().read();
      expect(new TextDecoder().decode(resumed.value)).toContain(": heartbeat");
      expect(calls).toContainEqual(["a", "a-1"]);
    } finally {
      abort.abort();
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  }, 10_000);
});
