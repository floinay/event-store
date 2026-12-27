import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { Client } from "pg";
import { EventStoreStack } from "../fixtures/event-store-stack.js";
const suite = process.env.RUN_INTEGRATION === "true" ? describe : describe.skip;
async function waitFor(check: () => boolean): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (check()) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error("demo did not reach expected step");
}
async function nextFrame(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  buffer: { text: string },
): Promise<{ cursor: string; state: unknown }> {
  while (true) {
    const index = buffer.text.indexOf("\n\n");
    if (index >= 0) {
      const frame = buffer.text.slice(0, index);
      buffer.text = buffer.text.slice(index + 2);
      const cursor = frame.match(/^id: (.+)$/m)?.[1];
      const data = frame.match(/^data: (.+)$/m)?.[1];
      if (cursor && data) return { cursor, state: JSON.parse(data) };
      continue;
    }
    const chunk = await reader.read();
    if (chunk.done) throw new Error("demo stream closed before expected event");
    buffer.text += new TextDecoder().decode(chunk.value);
  }
}
suite("runnable inventory feed demo", () => {
  const stack = new EventStoreStack();
  let databaseUrl: string;
  beforeAll(async () => {
    await stack.start();
    const url = new URL(stack.databaseUrl);
    url.pathname = "/postgres";
    const admin = new Client({ connectionString: url.toString() });
    await admin.connect();
    try {
      await admin.query(
        "CREATE DATABASE event_store_feed_demo TEMPLATE event_store OWNER event_store_owner",
      );
    } finally {
      await admin.end();
    }
    url.pathname = "/event_store_feed_demo";
    databaseUrl = url.toString();
  }, 180_000);
  afterAll(async () => {
    await stack.stop();
  }, 60_000);
  it("runs exact executable, reads the DB-backed snapshot, streams updates and reconnects from the last delivered cursor", async () => {
    const child = spawn(
      process.execPath,
      [
        fileURLToPath(
          new URL(
            "../../examples/inventory/dist/feed-demo.js",
            import.meta.url,
          ),
        ),
      ],
      {
        env: { ...process.env, DATABASE_URL: databaseUrl },
        stdio: ["pipe", "pipe", "pipe"],
      },
    );
    const exit = once(child, "exit");
    let output = "",
      errors = "";
    child.stdout.setEncoding("utf8").on("data", (data) => {
      output += data;
    });
    child.stderr.setEncoding("utf8").on("data", (data) => {
      errors += data;
    });
    let streamAbort: AbortController | undefined;
    const prompts = () =>
      output.split("Press Enter to deliver the next synthetic event...")
        .length - 1;
    try {
      await waitFor(() => prompts() >= 1 || child.exitCode !== null);
      expect(child.exitCode, errors).toBeNull();
      const token = output.match(/Authorization: Bearer ([a-f0-9]+)/)?.[1];
      const base = output.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0];
      if (!token || !base) throw new Error("demo endpoint/token absent");
      const headers = { authorization: `Bearer ${token}` };
      const snapshot = (await (
        await fetch(`${base}/snapshot?scope=warehouse-a`, {
          headers,
          signal: AbortSignal.timeout(3000),
        })
      ).json()) as { cursor: string; state: unknown };
      expect(snapshot.state).toEqual([
        {
          item_id: "019b0000-0000-7000-8000-000000000101",
          on_hand: "10",
          reserved: "0",
          available: "10",
        },
      ]);
      streamAbort = new AbortController();
      const stream = await fetch(
        `${base}/stream?scope=warehouse-a&cursor=${snapshot.cursor}`,
        {
          headers,
          signal: AbortSignal.any([
            streamAbort.signal,
            AbortSignal.timeout(10_000),
          ]),
        },
      );
      const reader = stream.body!.getReader();
      const buffer = { text: "" };
      child.stdin.write("\n");
      const second = await nextFrame(reader, buffer);
      expect(second.state).toHaveLength(2);
      await waitFor(() => prompts() >= 2);
      streamAbort.abort();
      streamAbort = new AbortController();
      // Disconnect before the third update, so reconnect must replay it from DB.
      child.stdin.write("\n");
      await waitFor(() => prompts() >= 3);
      const resumed = await fetch(
        `${base}/stream?scope=warehouse-a&cursor=${snapshot.cursor}`,
        {
          headers: { ...headers, "last-event-id": second.cursor },
          signal: AbortSignal.any([
            streamAbort.signal,
            AbortSignal.timeout(10_000),
          ]),
        },
      );
      const resumedReader = resumed.body!.getReader();
      const resumedBuffer = { text: "" };
      const third = await nextFrame(resumedReader, resumedBuffer);
      expect(third.state).toMatchObject([
        { reserved: "4", available: "6" },
        { reserved: "0", available: "5" },
      ]);
      child.stdin.write("\n");
      const fourth = await nextFrame(resumedReader, resumedBuffer);
      expect(fourth.state).toMatchObject([
        { on_hand: "10", reserved: "4", available: "6" },
        { on_hand: "5", reserved: "2", available: "3" },
      ]);
      await waitFor(() =>
        output.includes("Press Enter to stop the demo server"),
      );
      expect(
        await (
          await fetch(`${base}/snapshot?scope=warehouse-a`, {
            headers,
            signal: AbortSignal.timeout(3000),
          })
        ).json(),
      ).toEqual({ cursor: fourth.cursor, state: fourth.state });
      streamAbort.abort();
      child.stdin.write("\n");
      expect((await exit)[0], errors).toBe(0);
    } finally {
      streamAbort?.abort();
      if (child.exitCode === null) child.kill();
      await exit;
    }
  }, 30_000);
});
