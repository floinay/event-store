# Matched-rate live-delivery and fixed-manifest rebuild benchmark

This opt-in synthetic benchmark compares the exact public baseline
`c83ac010aac4b1a4961fb42fa566b3ec5eb6dd75` and candidate
`8519021626651532abb4d1d3f0a97b9704efa670`. Apply the **same benchmark-only**
patch (the test and its fixture counter getter) to each separate checkout;
rebuild each revision's own runtime/dependencies. No private production code,
workload, infrastructure, data or credentials are required. The harness verifies
the named revision's runtime/migration/config diff is empty before startup.

```sh
npm ci
npm run build
BENCHMARK_REVISION=c83ac010aac4b1a4961fb42fa566b3ec5eb6dd75 RUN_MATCHED_RATE_BENCHMARK=true BENCHMARK_OUTPUT=/tmp/matched-rate-result.json \
  npx vitest run --no-file-parallelism tests/performance/matched-rate-live-backfill.test.ts
# In the candidate checkout with the identical test patch:
BENCHMARK_REVISION=8519021626651532abb4d1d3f0a97b9704efa670 RUN_MATCHED_RATE_BENCHMARK=true BENCHMARK_OUTPUT=/tmp/matched-rate-result.json \
  npx vitest run --no-file-parallelism tests/performance/matched-rate-live-backfill.test.ts
```

The test uses the actual gRPC Event Store service, PostgreSQL, Kafka and
Debezium integration fixture. It sends one event per append at a fixed offered
20 events/second, 80 warmup, two steady 120-event measurement windows and one 120-event live + rebuild-attempt window
under unchanged service settings. 64 stable synthetic stream keys preserve
partition mapping between versions. At most 16 requests are in flight; late
scheduler slots and dropped/failed appends are recorded. The run fails on
any measured append error/drop, missing Kafka or durable projection receipt,
or mismatched projection outcomes. No closed-loop backoff alters the offered
slot schedule; offered actual duration, scheduling lateness, successful goodput
and the fixed expected count are reported.

Each event reaches two independent durable members of one shared Kafka group;
each projection writes 20 deterministic row mutations with 128-byte row
payloads, including periodic tombstones. Per-stream rows are disjoint, so
cross-partition interleaving does not affect the final sorted row-state digest.
Before the third window, capture a fixed namespace manifest containing all completed
warmup/earlier events. Concurrently attempt to fold that manifest in 16-record pages as
new live events arrive. The baseline is expected to fail closed on its known
numeric ordinal ordering defect and refuse incomplete activation. The candidate
must complete historical application, commit its transactional ready marker and
refuse stale source activation after live writes. Both must retain the existing
live generation. The candidate is not credited with an online
cutover claim. Manifest capture and post-window refusal/checks are excluded from
measured offered live window; the concurrent rebuild is included.

## Observations and limitations

- Invocation→Kafka first receipt uses a separate real read-committed observer
  group; timestamp is sampled before parsing. The service invocation and
  observer are measured in a common monotonic harness clock. Invocation→ACK
  and invocation→both projections durably visible are separate spans.
- Both-projection visibility uses a transaction-local per-member SQL marker
  after row mutations, queried every 25 ms. The observed time is an upper
  bound on actual commit visibility, including poll/query delay. Raw Kafka
  observer→durable visibility is a signed difference between independent
  consumers, not exact worker receipt→DB commit; negative observations remain
  reported rather than clipped or fabricated.
- At measurement boundaries, resource capture attempts cgroup v2 CPU usage,
  memory current and block-I/O counters for **only** this fixture's PostgreSQL,
  Kafka and Connect containers. If unavailable, values are null. Host `ps`
  snapshots measure Event Store child CPU and boundary RSS where supported;
  Node harness CPU/RSS and PostgreSQL WAL LSN delta are also recorded. CPU,
  WAL and I/O are normalized per 1,000 successfully completed live events only
  in the two comparable steady phases; rebuild-attempt raw counters are retained
  but must not be compared as equivalent work. Memory samples are boundary
  usage, not peak RSS/memory. Container reads are sequential boundary snapshots,
  not synchronized tracing. Docker runtime/background WAL activity and
  instrumentation contribute to these measurements.
- Two comparable steady measurements and one unequal rebuild attempt in each fresh local fixture are **not** a capacity
  test, production SLO, fault-injection suite or certification of the 50 ms
  target. Record raw output, exact revisions and environment; compare offered
  counts, observed delivery and identical model digests before interpreting
  latency/resource ratios. Keep all benchmark profiles/device state matched.
