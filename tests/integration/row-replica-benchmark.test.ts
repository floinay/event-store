import { spawn, type ChildProcess } from "node:child_process";
import { createServer } from "node:http";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve as pathResolve } from "node:path";
import { describe, expect, it } from "vitest";

const benchmark =
  process.env.RUN_REPLICA_BENCHMARK === "true" ? describe : describe.skip;
interface Report {
  ok: boolean;
  error?: string;
  runs: number;
  finalRows: number;
  finalRevision: number;
  digest: string;
  before: { nativeRequests: Record<string, Record<string, number>> };
  after: { nativeRequests: Record<string, Record<string, number>> };
}
benchmark("isolated native IndexedDB row replica benchmark", () => {
  it("compares exact compiled baseline against candidate with identical synthetic data", async () => {
    const baseline = process.env.REPLICA_BASELINE_DIST;
    if (!baseline)
      throw new Error(
        "REPLICA_BASELINE_DIST must point to independently compiled baseline package dist",
      );
    const runs = Number(process.env.REPLICA_BENCHMARK_RUNS ?? 20);
    if (!Number.isInteger(runs) || runs < 5 || runs > 50)
      throw new Error("REPLICA_BENCHMARK_RUNS must be 5..50");
    const fixture = new URL(
        "../fixtures/browser/row-replica-benchmark.mjs",
        import.meta.url,
      ),
      candidate = new URL("../../packages/row-replica/dist/", import.meta.url);
    // Load only known browser modules from the explicitly selected baseline and candidate.
    await readFile(join(pathResolve(baseline), "index.js"));
    await readFile(new URL("index.js", candidate));
    const profile = await mkdtemp(
      join(tmpdir(), "event-store-replica-benchmark-"),
    );
    let report!: (body: string) => void;
    const reported = new Promise<string>((resolve) => {
      report = resolve;
    });
    let child: ChildProcess | undefined,
      exited: Promise<void> | undefined,
      timer: ReturnType<typeof setTimeout> | undefined;
    const server = createServer((req, res) => {
      void (async () => {
        const path = new URL(req.url ?? "/", "http://localhost").pathname;
        if (path === "/") {
          res.setHeader("content-type", "text/html");
          res.end(
            '<!doctype html><meta charset="utf-8"><script type="module" src="/benchmark.js"></script>',
          );
          return;
        }
        if (path === "/benchmark.js") {
          res.setHeader("content-type", "text/javascript");
          res.end(await readFile(fixture));
          return;
        }
        const match =
          /^\/(before|after)\/(index|storage|indexeddb|replica|grouped)\.js$/.exec(
            path,
          );
        if (match) {
          res.setHeader("content-type", "text/javascript");
          const name = `${match[2]}.js`;
          res.end(
            await readFile(
              match[1] === "before"
                ? join(pathResolve(baseline), name)
                : new URL(name, candidate),
            ),
          );
          return;
        }
        if (path === "/result" && req.method === "POST") {
          let body = "";
          for await (const chunk of req) {
            body += String(chunk);
            if (body.length > 256 * 1024) {
              res.writeHead(413).end();
              return;
            }
          }
          report(body);
          res.writeHead(204).end();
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
        `http://127.0.0.1:${address.port}/?runs=${runs}`,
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
              `Browser exited before benchmark result: ${code}/${signal}\n${stderr}`,
            ),
          ),
        );
      });
      exited = new Promise<void>((resolve) => {
        child!.once("error", () => resolve());
        child!.once("close", () => resolve());
      });
      const timeout = new Promise<never>((_resolve, reject) => {
        timer = setTimeout(
          () => reject(new Error(`Browser benchmark timed out\n${stderr}`)),
          240_000,
        );
      });
      const raw = await Promise.race([reported, earlyExit, timeout]);
      const result = JSON.parse(raw) as Report;
      if (!result.ok) throw new Error(result.error ?? "Benchmark failed");
      expect(result.runs).toBe(runs);
      expect(result.finalRows).toBeGreaterThan(900);
      expect(result.finalRevision).toBe(3040);
      expect(result.digest).toMatch(/^[0-9a-f]{64}$/);
      // Assert deterministic structural improvements, never a noisy millisecond threshold.
      expect(result.after.nativeRequests.liveHot!.rowGetKey).toBe(40);
      expect(result.after.nativeRequests.liveHot!.rowGet).toBe(0);
      expect(result.before.nativeRequests.liveHot!.rowGet).toBe(400);
      expect(
        result.after.nativeRequests.liveHot!.rowPut! +
          result.after.nativeRequests.liveHot!.rowDelete!,
      ).toBeLessThan(
        result.before.nativeRequests.liveHot!.rowPut! +
          result.before.nativeRequests.liveHot!.rowDelete!,
      );
      const output = JSON.stringify(result, null, 2);
      console.log(`ROW_REPLICA_BENCHMARK_RESULT\n${output}`);
      if (process.env.REPLICA_BENCHMARK_OUTPUT)
        await writeFile(
          pathResolve(process.env.REPLICA_BENCHMARK_OUTPUT),
          `${output}\n`,
        );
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
  }, 270_000);
});
