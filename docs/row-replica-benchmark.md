# Browser row replica batching and A/B benchmark

The comparison baseline is the public draft commit `c83ac010aac4b1a4961fb42fa566b3ec5eb6dd75`. Its live-update path executes one full-row IndexedDB `get` then a write for each change; each request is awaited before the next. Snapshot page continuation similarly reads full values merely to check whether an ID exists and submits writes sequentially. This makes repeated updates to the same entities perform repeated storage requests and structured clones even though only the final row mutation is externally observable when the strict transaction commits.

## Candidate optimization

[`ReplicaTransaction`](../packages/row-replica/src/storage.ts) has two **optional**, backwards-compatible capabilities: existence probes without loading row state and distinct bulk row writes. Implementations that omit them retain the original row-by-row algorithm. [`IndexedDbReplicaStorage`](../packages/row-replica/src/indexeddb.ts) implements probes using native `getKey` and queues at most 64 native requests before awaiting their results. No transaction durability mode, scope, object-store schema, or transaction boundary is changed. Synchronous request-creation failure aborts the enclosing transaction before any earlier queued writes could commit.

[`applyRows`](../packages/row-replica/src/replica.ts) probes unique entity IDs once, simulates **every ordered transition** in memory (including intermediate row-count limits), then submits only the final distinct puts/deletes. This preserves revision advancement, applied/duplicate counts, gap detection, final row revisions, and intermediate capacity rejection even if a temporary row would vanish before commit. Snapshot writes use the same bounded queue; continuation probes still reject any repeated entity before the transaction commits. Epoch and binding-fence verification, cursor metadata and row writes remain transactionally coupled. No network or non-transaction operations are introduced inside a strict transaction. The memory adapter implements the optional interface for deterministic differential tests; it is not a production performance substitute for native IndexedDB.

### Structural operation evidence (not native browser latency)

One local, temporary IndexedDB API emulator (`fake-indexeddb` 6.2.5, not added to this project's dependencies) exercised both independently compiled versions of the same benchmark fixture. Five measured repetitions per version, two warmups and one separate instrumentation run per version matched the same final 992 rows, revision 3040 and SHA-256 of serialized deterministic ordered rows:

`8e1697f6379b71bb261489b861d33411959e8666de3354a889564534ec910ebc`

The JS-visible object-store method counts were:

| Synthetic phase                                                  | Baseline row reads + writes  | Candidate row probes + writes           | Strict transactions (each version) |
| ---------------------------------------------------------------- | ---------------------------- | --------------------------------------- | ---------------------------------- |
| 1,000-row staged replacement (4 pages)                           | 750 full gets + 1,000 writes | 750 key-only gets + 1,000 queued writes | 4                                  |
| Activation and removal of previous slot                          | 0 reads + 1 range delete     | unchanged                               | 1                                  |
| 400 distinct entity updates                                      | 400 full gets + 400 writes   | 400 key-only gets + 400 queued writes   | 1                                  |
| 400 hot updates / 40 distinct IDs                                | 400 full gets + 400 writes   | 40 key-only gets + 40 writes            | 1                                  |
| Group connection, 120 changes in 3 frames / 20 hot IDs per frame | 120 full gets + 120 writes   | 60 key-only gets + 60 writes            | 4                                  |
| Group reconnect, same 120-change shape                           | 120 full gets + 120 writes   | 60 key-only gets + 60 writes            | 4                                  |

These are native-API-shaped method calls observed through the emulator, not actual browser disk I/O, CPU time, memory, or performance milliseconds. In particular, distinct-key and snapshot phases have unchanged row request totals; batching reduces serialized waits and old-state materialization, not the number of keys that must be written. The hot case has 90% fewer row requests; the grouped cases each have 50% fewer. The emulator is not a browser latency measure. The native test below separately verified the same request counts and final digest.

## Reproduce a native comparison

Use a separate checkout of the exact baseline, independently compile its browser package, then compile the candidate. Do not point the benchmark at a release build with unrelated changes or at a production browser profile. For example, from the candidate public repository:

```sh
BASELINE_DIR="$(mktemp -d)/event-store-baseline"
git clone --no-local --no-checkout . "$BASELINE_DIR"
git -C "$BASELINE_DIR" checkout --detach c83ac010aac4b1a4961fb42fa566b3ec5eb6dd75
(cd "$BASELINE_DIR" && npm ci --ignore-scripts && npx tsc -b packages/row-replica)
# Candidate's locked dependencies must already be installed.
npx tsc -b packages/row-replica
RUN_REPLICA_BENCHMARK=true \
REPLICA_BASELINE_DIST="$BASELINE_DIR/packages/row-replica/dist" \
REPLICA_BENCHMARK_OUTPUT=/tmp/event-store-replica-benchmark.json \
CHROMIUM_PATH=/path/to/chromium-or-chrome \
  npx vitest run --no-file-parallelism tests/integration/row-replica-benchmark.test.ts
```

A browser fixture served solely on localhost loads baseline/candidate browser modules side by side in one brand-new temporary headless-browser profile. It uses distinct transient database names but identical synthetic principal, binding, scope, row IDs, revisions, payloads and change sequence. Each sample creates a previous 200-row active slot (setup, untimed), stages a 1,000-row replacement in 250-row pages, activates it, applies 400 distinct updates, applies 400 hot updates over 40 IDs, and consumes two grouped connections with 120 changes each (three 40-change frames, 20 hot IDs). The second connection must use the previously committed per-binding cursor. Each run verifies the complete sorted local row state and final cursor; each transient database is removed after closing its connection, and the test terminates its own browser and removes the temporary profile.

The benchmark defaults to 20 measured runs per variant and two warmups. `REPLICA_BENCHMARK_RUNS` may be set to an integer from 5–50. Execution order alternates before/after and after/before. Each phase measures `performance.now()` elapsed including its transaction commit, excluding setup, data generation, final equality/digest verification and cleanup. Group phases include connection creation, a fixed UTF-8/SSE stream parser and persistence, with a synthetic in-browser response; they don't measure network latency. One separate untimed instrumented run per variant counts JS-visible row and metadata requests plus strict transactions, avoiding instrumentation overhead in timed samples. The JSON includes individual samples, nearest-rank p50/p95/p99, browser user agent, workload, exact final digest and operation counts. At small sample sizes p99 ordinarily equals the maximum; these are descriptive synthetic results, not SLA or production claims. Capture host, browser and exact commit identities separately alongside the JSON. CPU time, process memory, actual disk I/O and production resource demand are **not measured** by the fixture.

The [browser benchmark fixture](../tests/fixtures/browser/row-replica-benchmark.mjs) and [driver](../tests/integration/row-replica-benchmark.test.ts) assert exact state equivalence and deterministic hot-key operation counts, not a noisy elapsed-time threshold. Browser smoke and replica regression/property tests remain separate correctness gates:

```sh
npx vitest run tests/unit/row-replica*.test.ts
RUN_BROWSER_INTEGRATION=true CHROMIUM_PATH=/path/to/chromium-or-chrome \
  npx vitest run tests/integration/row-replica-browser.test.ts
```

The optional benchmark is off in ordinary unit/integration runs. In an isolated development container where browser sandboxing is unavailable, the explicit `CHROMIUM_NO_SANDBOX=true` option is restricted to the fixture's temporary local synthetic profile; it is not a production/browser security recommendation.

## Measured native Chrome comparison, 2026-12-27

Baseline: `c83ac010aac4b1a4961fb42fa566b3ec5eb6dd75`.
Candidate: `d574f366e992662549b7f1315557aeaffe19a529`.
One isolated macOS arm64 M3 Max host, Chrome 159.0.8154.113 (headless)
with fresh temporary profile, Node 24.13.1. Twenty measured alternating runs
per variant, two warmups. Test passed 1/1, 8.86 s total. The separate actual
HTTP/IndexedDB browser smoke passed 1/1 in 0.658 s. The complete sorted
992-row state, revision 3040 and digest above matched; strict transaction
counts were identical. Native method counts confirmed the structural table.
Raw samples: [replica-20261227.json](benchmark-results/replica-20261227.json).

| Phase             | Baseline p50 / p95 / p99 (ms) | Candidate p50 / p95 / p99 (ms) |
| ----------------- | ----------------------------: | -----------------------------: |
| Snapshot stage    |           84.8 / 90.8 / 100.4 |             42.0 / 48.6 / 61.1 |
| Snapshot activate |               1.8 / 2.1 / 2.2 |                1.9 / 2.6 / 2.9 |
| Live distinct     |            43.2 / 52.6 / 64.8 |             19.3 / 24.0 / 25.7 |
| Live hot          |            41.7 / 45.7 / 68.1 |                3.5 / 4.2 / 5.6 |
| Group initial     |            13.4 / 14.2 / 15.7 |                5.7 / 7.0 / 7.4 |
| Group reconnect   |            12.5 / 13.2 / 14.0 |                5.3 / 7.1 / 9.3 |

The largest benefit is the repeated-ID case (about 10.9x lower p95), not
an assumption that all browser operations are faster. The unchanged activation
path was slightly slower in this run (0.5 ms p95), so no activation improvement
is claimed. The grouped stream embeds synthetic frames, not real network
latency, and there is no browser CPU, memory or physical I/O measurement.
