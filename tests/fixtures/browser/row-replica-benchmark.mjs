// Synthetic benchmark. All data is generated here; no external requests or production inputs.
const before = await import("/before/index.js");
const after = await import("/after/index.js");
const runs = Number(new URL(location.href).searchParams.get("runs") ?? 20);
if (!Number.isInteger(runs) || runs < 5 || runs > 50)
  throw new Error("Invalid run count");
const warmups = 2;
const workload = {
  replacementRows: 1000,
  previousRows: 200,
  pageSize: 250,
  distinctUpdates: 400,
  hotUpdates: 400,
  hotIds: 40,
  groupedChangesPerConnection: 120,
  groupedFrameSize: 40,
  groupedHotIds: 20,
  stateTextBytes: 256,
};
const scope = "benchmark-scope",
  fence = { scope, generation: "benchmark-generation" };
const ids = Array.from(
  { length: workload.replacementRows },
  (_, i) => `item-${String(i).padStart(5, "0")}`,
);
const pos = (n) => ({ cursor: `cursor-${n}`, revision: String(n) });
const state = (n) => ({
  quantity: n,
  description: "x".repeat(workload.stateTextBytes),
});
const row = (entityId, n) => ({
  entityId,
  revision: String(n),
  state: state(n),
});
const upsert = (entityId, n) => ({
  ...pos(n),
  kind: "upsert",
  entityId,
  state: state(n),
});
const remove = (entityId, n) => ({ ...pos(n), kind: "delete", entityId });
const page = (n, snapshotId, rows, nextAfter) => ({
  ...pos(n),
  scope,
  generation: fence.generation,
  snapshotId,
  rows,
  ...(nextAfter ? { nextAfter } : {}),
});
const assert = (value, message) => {
  if (!value) throw new Error(message);
};
const expectedRequests = () => ({
  rowGet: 0,
  rowGetKey: 0,
  rowPut: 0,
  rowDelete: 0,
  rowCursor: 0,
  metadataGet: 0,
  metadataPut: 0,
  metadataDelete: 0,
  transactions: 0,
  strictTransactions: 0,
});
const phaseNames = [
  "snapshotStage",
  "snapshotActivate",
  "liveDistinct",
  "liveHot",
  "groupInitial",
  "groupReconnect",
];

// Count JS-visible native requests in separate, untimed runs: instrumentation must
// not add listener/monkey-patching overhead to either timed implementation.
function countNativeRequests() {
  let counts = expectedRequests(),
    restore = [];
  for (const method of ["get", "getKey", "put", "delete", "openCursor"]) {
    const original = IDBObjectStore.prototype[method];
    IDBObjectStore.prototype[method] = function (...args) {
      const key =
        this.name === "rows"
          ? {
              get: "rowGet",
              getKey: "rowGetKey",
              put: "rowPut",
              delete: "rowDelete",
              openCursor: "rowCursor",
            }[method]
          : {
              get: "metadataGet",
              getKey: "metadataGet",
              put: "metadataPut",
              delete: "metadataDelete",
            }[method];
      if (key) counts[key]++;
      return original.apply(this, args);
    };
    restore.push(() => {
      IDBObjectStore.prototype[method] = original;
    });
  }
  const original = IDBDatabase.prototype.transaction;
  IDBDatabase.prototype.transaction = function (...args) {
    counts.transactions++;
    if (args[2]?.durability === "strict") counts.strictTransactions++;
    return original.apply(this, args);
  };
  restore.push(() => {
    IDBDatabase.prototype.transaction = original;
  });
  return {
    reset() {
      counts = expectedRequests();
    },
    read() {
      return { ...counts };
    },
    close() {
      for (const fn of restore.reverse()) fn();
    },
  };
}
const deleteDatabase = (name) =>
  new Promise((resolve, reject) => {
    const req = indexedDB.deleteDatabase(name);
    req.onsuccess = resolve;
    req.onerror = () => reject(req.error);
    req.onblocked = () =>
      reject(new Error("Benchmark database delete blocked"));
  });
let sequence = 0;
async function run(module, variant, counter) {
  const name = `replica-benchmark-${variant}-${++sequence}`;
  const storage = await module.IndexedDbReplicaStorage.open({ name });
  const time = {},
    operations = {};
  async function measure(phase, fn) {
    counter?.reset();
    const start = performance.now();
    const value = await fn();
    time[phase] = performance.now() - start;
    if (counter) operations[phase] = counter.read();
    return value;
  }
  try {
    const replica = await (
      await new module.RowReplica(storage, {
        maxRows: workload.replacementRows + 50,
      }).openPrincipal("benchmark-principal")
    ).openBinding("benchmark-binding", fence);
    const old = await replica.beginSnapshot(
      page(
        1000,
        "previous",
        ids.slice(0, workload.previousRows).map((id, i) => row(id, i + 1)),
      ),
    );
    await replica.activateSnapshot(old.slot, pos(1000));
    const expected = new Map(ids.map((id, i) => [id, row(id, i + 1001)]));
    const currentRows = [...expected.values()];
    let rev = 2000;
    const stage = await measure("snapshotStage", async () => {
      let staged;
      for (let i = 0; i < currentRows.length; i += workload.pageSize) {
        const rows = currentRows.slice(i, i + workload.pageSize),
          next =
            i + workload.pageSize < currentRows.length
              ? rows.at(-1).entityId
              : undefined;
        const input = page(rev, "replacement", rows, next);
        staged = staged
          ? await replica.appendSnapshotPage(
              staged.slot,
              staged.nextAfter,
              input,
            )
          : await replica.beginSnapshot(input);
      }
      assert(staged.nextAfter === null, "snapshot not complete");
      return staged;
    });
    await measure("snapshotActivate", () =>
      replica.activateSnapshot(stage.slot, pos(rev)),
    );
    const applyExpected = (changes) => {
      for (const c of changes) {
        if (c.kind === "delete") expected.delete(c.entityId);
        else
          expected.set(c.entityId, {
            entityId: c.entityId,
            revision: c.revision,
            state: c.state,
          });
      }
    };
    let changes = Array.from({ length: workload.distinctUpdates }, (_, i) =>
      upsert(ids[i], ++rev),
    );
    applyExpected(changes);
    const distinct = await measure("liveDistinct", () =>
      replica.applyLiveChanges(changes),
    );
    assert(
      distinct.kind === "applied" && distinct.applied === changes.length,
      "distinct updates rejected",
    );
    changes = Array.from({ length: workload.hotUpdates }, (_, i) =>
      i % 7 === 0
        ? remove(ids[i % workload.hotIds], ++rev)
        : upsert(ids[i % workload.hotIds], ++rev),
    );
    applyExpected(changes);
    const hot = await measure("liveHot", () =>
      replica.applyLiveChanges(changes),
    );
    assert(
      hot.kind === "applied" && hot.applied === changes.length,
      "hot updates rejected",
    );
    // Transport input is deliberately prebuilt and in-browser: this phase measures
    // grouped protocol opening, UTF-8/SSE parsing, cursor reads, durable applies, not network latency.
    for (const phase of ["groupInitial", "groupReconnect"]) {
      const from = pos(rev);
      changes = Array.from(
        { length: workload.groupedChangesPerConnection },
        (_, i) =>
          i % 9 === 0
            ? remove(ids[500 + (i % workload.groupedHotIds)], ++rev)
            : upsert(ids[500 + (i % workload.groupedHotIds)], ++rev),
      );
      applyExpected(changes);
      let text = ": keepalive\n\n";
      for (
        let offset = 0;
        offset < changes.length;
        offset += workload.groupedFrameSize
      ) {
        const chunk = changes.slice(offset, offset + workload.groupedFrameSize);
        text += `event: changes\ndata: ${JSON.stringify({ subscriptionId: "stock", cursor: chunk.at(-1).cursor, changes: chunk })}\n\n`;
      }
      const wire = new TextEncoder().encode(text);
      const chunks = [];
      for (let i = 0; i < wire.length; i += 1024)
        chunks.push(wire.slice(i, i + 1024));
      await measure(phase, async () => {
        const group = await module.GroupedReplicaConnection.open([
          { id: "stock", replica },
        ]);
        await module.consumeGroupedReplicaStream("/synthetic-group", group, {
          fetch: async (_url, init) => {
            assert(init.method === "POST", "group not POST");
            assert(
              init.body ===
                JSON.stringify({
                  subscriptions: [{ id: "stock", scope, cursor: from.cursor }],
                }),
              "wrong reconnect cursor",
            );
            return new Response(
              new ReadableStream({
                start(controller) {
                  for (const chunk of chunks) controller.enqueue(chunk);
                  controller.close();
                },
              }),
              { headers: { "content-type": "text/event-stream" } },
            );
          },
        });
      });
    }
    const actual = [];
    let afterId, token;
    do {
      const local = await replica.readPage({
        limit: 250,
        ...(afterId ? { after: afterId, expected: token } : {}),
      });
      actual.push(...local.rows);
      afterId = local.nextAfter;
      token = local.token;
    } while (afterId);
    const wanted = [...expected.values()].sort((a, b) =>
      a.entityId.localeCompare(b.entityId),
    );
    assert(
      JSON.stringify(actual) === JSON.stringify(wanted),
      "final rows diverged",
    );
    assert(
      token.cursor === pos(rev).cursor && token.revision === String(rev),
      "final cursor diverged",
    );
    const digest = Array.from(
      new Uint8Array(
        await crypto.subtle.digest(
          "SHA-256",
          new TextEncoder().encode(JSON.stringify(actual)),
        ),
      ),
    )
      .map((b) => b.toString(16).padStart(2, "0"))
      .join("");
    return {
      time,
      operations,
      finalRows: actual.length,
      finalRevision: rev,
      digest,
    };
  } finally {
    storage.close();
    await deleteDatabase(name);
  }
}
function percentile(values, p) {
  const ordered = [...values].sort((a, b) => a - b);
  return Number(
    ordered[Math.max(0, Math.ceil(p * ordered.length) - 1)].toFixed(3),
  );
}
function summarize(values) {
  return Object.fromEntries(
    phaseNames.map((phase) => {
      const ms = values.map((v) => v.time[phase]);
      return [
        phase,
        {
          p50Ms: percentile(ms, 0.5),
          p95Ms: percentile(ms, 0.95),
          p99Ms: percentile(ms, 0.99),
          samplesMs: ms.map((n) => Number(n.toFixed(3))),
        },
      ];
    }),
  );
}
try {
  const samples = { before: [], after: [] },
    counters = {};
  let expectedDigest;
  for (let i = -warmups; i < runs; i++) {
    for (const variant of i % 2 === 0
      ? ["before", "after"]
      : ["after", "before"]) {
      const result = await run(variant === "before" ? before : after, variant);
      if (expectedDigest === undefined) expectedDigest = result.digest;
      assert(
        result.digest === expectedDigest,
        "variant/run final data diverged",
      );
      if (i >= 0) samples[variant].push(result);
    }
  }
  for (const variant of ["before", "after"]) {
    const counter = countNativeRequests();
    try {
      counters[variant] = await run(
        variant === "before" ? before : after,
        variant,
        counter,
      );
      assert(
        counters[variant].digest === expectedDigest,
        "instrumented data diverged",
      );
    } finally {
      counter.close();
    }
  }
  const report = {
    ok: true,
    userAgent: navigator.userAgent,
    workload,
    warmups,
    runs,
    percentileMethod:
      "nearest-rank, descriptive only; p99 often equals max at small n",
    timing:
      "performance.now around phase, excludes setup/cleanup/final verification and native-request counting; group uses fixed in-browser SSE chunks, no network timing",
    resourceLimits:
      "JS-visible native IDB request counts and strict transactions, not disk IO; CPU time, memory and actual disk IO unavailable",
    finalRows: counters.before.finalRows,
    finalRevision: counters.before.finalRevision,
    digest: expectedDigest,
    before: {
      elapsed: summarize(samples.before),
      nativeRequests: counters.before.operations,
    },
    after: {
      elapsed: summarize(samples.after),
      nativeRequests: counters.after.operations,
    },
  };
  await fetch("/result", { method: "POST", body: JSON.stringify(report) });
} catch (error) {
  await fetch("/result", {
    method: "POST",
    body: JSON.stringify({ ok: false, error: error.stack ?? String(error) }),
  });
}
