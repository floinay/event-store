import { spawn, type ChildProcess } from "node:child_process";
import { createServer } from "node:http";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
const integration =
  process.env.RUN_BROWSER_INTEGRATION === "true" ? describe : describe.skip;

integration("real browser IndexedDB row replica", () => {
  it("persists, rolls back, reconnects over grouped HTTP and revokes stale handles", async () => {
    const profile = await mkdtemp(join(tmpdir(), "event-store-row-replica-"));
    const fixture = new URL(
      "../fixtures/browser/row-replica-smoke.mjs",
      import.meta.url,
    );
    const dist = new URL("../../packages/row-replica/dist/", import.meta.url);
    let groupedPosts = 0;
    let report!: (value: string) => void;
    const reported = new Promise<string>((resolve) => {
      report = resolve;
    });
    let child: ChildProcess | undefined;
    let exited: Promise<void> | undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const server = createServer((req, res) => {
      void (async () => {
        const path = new URL(req.url ?? "/", "http://localhost").pathname;
        if (path === "/") {
          res.setHeader("content-type", "text/html");
          res.end(
            '<!doctype html><meta charset="utf-8"><pre id="result">PENDING</pre><script type="module" src="/smoke.js"></script>',
          );
          return;
        }
        if (path === "/smoke.js") {
          res.setHeader("content-type", "text/javascript");
          res.end(await readFile(fixture));
          return;
        }
        const moduleName =
          /^\/replica\/(index|storage|indexeddb|replica|grouped)\.js$/.exec(
            path,
          )?.[1];
        if (moduleName) {
          res.setHeader("content-type", "text/javascript");
          res.end(await readFile(new URL(`${moduleName}.js`, dist)));
          return;
        }
        if (path === "/result" && req.method === "POST") {
          let body = "";
          for await (const chunk of req) {
            body += String(chunk);
            if (body.length > 16384) {
              res.writeHead(413).end();
              return;
            }
          }
          report(body);
          res.writeHead(204).end();
          return;
        }
        if (path === "/group" && req.method === "POST") {
          let body = "";
          for await (const chunk of req) {
            body += String(chunk);
            if (body.length > 4096) {
              res.writeHead(413).end();
              return;
            }
          }
          if (
            body !==
            JSON.stringify({
              subscriptions: [
                {
                  id: "stock-subscription",
                  scope: "warehouse-a",
                  cursor: "cursor-6",
                },
              ],
            })
          ) {
            res.writeHead(400).end();
            return;
          }
          groupedPosts++;
          res.setHeader("content-type", "text/event-stream");
          res.write(": heartbeat\n\n");
          res.end(
            `event: changes\ndata: ${JSON.stringify({
              subscriptionId: "stock-subscription",
              cursor: "cursor-8",
              changes: [
                {
                  cursor: "cursor-7",
                  revision: "7",
                  entityId: "b",
                  kind: "delete",
                },
                {
                  cursor: "cursor-8",
                  revision: "8",
                  entityId: "c",
                  kind: "upsert",
                  state: { quantity: 30 },
                },
              ],
            })}\n\n`,
          );
          return;
        }
        res.writeHead(404).end();
      })().catch(() => {
        if (!res.headersSent) res.writeHead(500);
        res.end();
      });
    });
    try {
      await new Promise<void>((resolve) =>
        server.listen(0, "127.0.0.1", resolve),
      );
      const address = server.address();
      if (!address || typeof address === "string")
        throw new Error("Server address unavailable");
      const args = [
        "--headless",
        "--disable-gpu",
        "--disable-background-networking",
        "--disable-sync",
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-extensions",
        `--user-data-dir=${profile}`,
        `http://127.0.0.1:${address.port}/`,
      ];
      if (process.env.CHROMIUM_NO_SANDBOX === "true")
        args.unshift("--no-sandbox");
      child = spawn(process.env.CHROMIUM_PATH ?? "chromium", args, {
        stdio: ["ignore", "ignore", "pipe"],
      });
      let stderr = "";
      child.stderr?.on("data", (chunk) => {
        stderr = (stderr + String(chunk)).slice(-8000);
      });
      const earlyExit = new Promise<never>((_resolve, reject) => {
        child!.once("error", reject);
        child!.once("exit", (code, signal) =>
          reject(
            new Error(
              `Browser exited before smoke result: ${code}/${signal}\n${stderr}`,
            ),
          ),
        );
      });
      // Separate completion for bounded cleanup; no existing browser profile is used.
      exited = new Promise<void>((resolve) => {
        child!.once("error", () => resolve());
        child!.once("close", () => resolve());
      });
      const timedOut = new Promise<never>((_resolve, reject) => {
        timer = setTimeout(
          () => reject(new Error(`Browser smoke timed out\n${stderr}`)),
          40_000,
        );
      });
      const result = await Promise.race([reported, earlyExit, timedOut]);
      expect(result).toBe("ROW_REPLICA_BROWSER_PASS");
      expect(groupedPosts).toBe(1);
    } finally {
      if (timer) clearTimeout(timer);
      if (child && child.exitCode === null && child.signalCode === null) {
        child.kill("SIGTERM");
        let killTimer: ReturnType<typeof setTimeout> | undefined;
        try {
          await Promise.race([
            exited,
            new Promise<void>((resolve) => {
              killTimer = setTimeout(() => {
                child!.kill("SIGKILL");
                resolve();
              }, 3000);
            }),
          ]);
        } finally {
          if (killTimer) clearTimeout(killTimer);
        }
        await exited;
      }
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await rm(profile, { recursive: true, force: true });
    }
  }, 60_000);
});
