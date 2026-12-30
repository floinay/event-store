import { createServer } from "node:http";
import { once } from "node:events";
import { describe, expect, it } from "vitest";
import {
  createSnapshotFeedHandler,
  type SnapshotFeedReader,
} from "@event-store/projection-runtime";

describe("snapshot feed HTTP contract", () => {
  it("authorizes scope, reconnects from Last-Event-ID, bounds clients and resets expired cursors", async () => {
    const cursorCalls: string[] = [];
    let allow = true;
    const feed: SnapshotFeedReader = {
      snapshot: async () => ({ cursor: "c1", state: { quantity: 1 } }),
      readAfter: async (_scope, cursor) => {
        cursorCalls.push(cursor);
        if (cursor === "old") return { type: "resync" };
        if (cursor === "c1")
          return {
            type: "changes",
            changes: [{ cursor: "c2", state: { quantity: 2 } }],
          };
        return { type: "changes", changes: [] };
      },
    };
    const handler = createSnapshotFeedHandler(feed, {
      authorize: async (req, scope) =>
        allow &&
        req.headers.authorization === "Bearer test" &&
        scope === "warehouse-a",
      maxClients: 1,
      pollMs: 50,
    });
    const server = createServer((req, res) => {
      void handler(req, res);
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    if (!address || typeof address === "string")
      throw new Error("server address");
    const base = `http://127.0.0.1:${address.port}`;
    const headers = { authorization: "Bearer test" };
    const abort = new AbortController();
    try {
      expect(
        (await fetch(`${base}/snapshot?scope=warehouse-b`, { headers })).status,
      ).toBe(403);
      expect((await fetch(`${base}/snapshot?scope=warehouse-a`)).status).toBe(
        403,
      );
      expect(
        await (
          await fetch(`${base}/snapshot?scope=warehouse-a`, { headers })
        ).json(),
      ).toEqual({ cursor: "c1", state: { quantity: 1 } });
      const reset = await fetch(`${base}/stream?scope=warehouse-a&cursor=old`, {
        headers,
      });
      expect(await reset.text()).toContain("event: resync");
      const stream = await fetch(
        `${base}/stream?scope=warehouse-a&cursor=old`,
        {
          headers: { ...headers, "last-event-id": "c1" },
          signal: abort.signal,
        },
      );
      expect(stream.headers.get("content-type")).toContain("text/event-stream");
      const reader = stream.body!.getReader();
      let frames = "";
      while (!frames.includes("id: c2")) {
        const chunk = await reader.read();
        if (chunk.done) break;
        frames += new TextDecoder().decode(chunk.value);
      }
      expect(frames).toContain('event: snapshot\ndata: {"quantity":2}');
      expect(cursorCalls).toContain("c1");
      expect(
        (await fetch(`${base}/stream?scope=warehouse-a&cursor=c2`, { headers }))
          .status,
      ).toBe(503);
      allow = false;
      let ended = false;
      for (let i = 0; i < 10; i++) {
        const chunk = await reader.read();
        if (chunk.done) {
          ended = true;
          break;
        }
      }
      expect(ended).toBe(true);
    } finally {
      abort.abort();
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  }, 10_000);
});
