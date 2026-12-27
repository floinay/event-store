# Benchmark methodology

## Define the spans first

A useful benchmark reports the measurement boundary explicitly. These spans
answer different questions.

| Span                           | Start and end                                                                  | Existing coverage                                                                |
| ------------------------------ | ------------------------------------------------------------------------------ | -------------------------------------------------------------------------------- |
| Durable append ACK             | Client invocation to Event Store ACK                                           | CDC latency test and direct PostgreSQL append benchmark (different entry points) |
| Commit observation to consumer | Event Store's SQL-completion timestamp to Kafka callback entry, before parsing | CDC latency test                                                                 |
| Command to consumer            | Command client invocation to first matching Kafka callback                     | CDC latency test (monotonic, same producer/consumer test process)                |
| Consumer to read-model commit  | Consumer receive to durable projection transaction commit                      | Synthetic row-journal benchmark, no Kafka/network component                      |
| Command to browser             | Command invocation to visible, committed read-model update                     | Proposed end-to-end benchmark                                                    |
| Historical rebuild             | Start a new generation to validated ready/active generation                    | Proposed separate benchmark                                                      |

The current commit observation is sampled immediately after successful SQL
statement completion, not the timestamp of the physical WAL write. The probe
uses wall-clock samples across processes, so synchronize clocks and report the
clock uncertainty if running on separate hosts. Monotonic durations should be
used when the start and end are measured by the same process.

See [targeted integration reliability evidence](reliability-evidence.md)
for the latest demonstrated failure boundaries. That run is not a latency
or rebuild-throughput benchmark.

A previously recorded latency is not evidence of a current production result.
Transport latency does not prove projection or browser latency. Throughput and
latency distributions must be reported separately.

## Reproduce the existing tests

Use a disposable development environment with Docker, a compatible Node.js
version (see `.nvmrc`), npm and adequate memory/CPU. Do not point the tools at
production services. The fixture starts PostgreSQL, Kafka and Debezium; tests
may intentionally break and restart them.

```bash
npm ci
npm run test:unit
npm run test:integration
npm run build
RUN_LATENCY=true npx vitest run --no-file-parallelism tests/performance/cdc-latency.test.ts
```

An explicit higher-load profile using existing parameters:

```bash
RUN_LATENCY=true \
LATENCY_SAMPLE_COUNT=1000 \
LATENCY_CONCURRENCY=4 \
LATENCY_BATCH_SIZE=1 \
LATENCY_PAYLOAD_BYTES=128 \
LATENCY_STREAM_COUNT=1000 \
npx vitest run --no-file-parallelism tests/performance/cdc-latency.test.ts
```

This is a candidate experiment, not a measured result. The existing thresholds
remain the test's regression limits; a failed threshold must be reported.
For an externally supplied local, migrated database, `npm run benchmark`
measures direct PostgreSQL appends, not the gRPC/CDC path. Its output is not
comparable to a full command-to-consumer latency without noting the entry point.

The current CDC test records the first receipt for each event ID, requires all
expected event IDs to arrive, and separately tracks physical duplicates. It
supports Connect and Kafka restart profiles. Its steady-state latency
distribution excludes events overlapping the fault window. Always report the
full recovery window and delivery-integrity results separately, not only the
steady-state percentile values.

## Report template

Store a raw machine-readable result alongside a short human reading of the
result. Include:

- Git commit SHA and clean/dirty checkout state; test command and all arguments.
- OS, CPU, assigned CPU/memory, disk, container settings, service versions.
- Clock method, sample count, warm-up, duration and run count.
- Payload size, stream cardinality, batch size, concurrency, target append rate,
  achieved throughput and write/replication durability settings.
- Mean, p50, p95, p99, maximum, failures, lost events, physical duplicates,
  and whether logical duplicates altered the model.
- For fault scenarios: time to recover, backlogged events, catch-up time and
  confirmation that every expected event was delivered.
- For rebuilds: total history size, relevant events, batch limits, elapsed time,
  records per second, digest or row-count equivalence with the existing model,
  consistency check and time to in-place cutover.
- Separate known limitations, unmeasured spans and missing infrastructure from
  actual results.

Use several repeated runs under the same configuration. Small specimens cannot
establish extreme-tail percentiles; increase sample size before publishing p99.9.
A passing CI threshold on shared hardware is a regression signal, not a product
SLO. Dedicated-environment release thresholds are different and should be
validated on the intended workload and hardware before making any claim.

## Measured: incremental row-journal transactions

This experiment compares two **public Event Store revisions**, not an external
application baseline. The [opt-in benchmark](../tests/performance/row-journal-throughput.test.ts)
uses the actual `ProjectionTransactionRunner` and row journal in an isolated
PostgreSQL fixture. It alternates baseline and candidate over three repeated
runs at each profile: 1, 20 and 100 disjoint row mutations per consumed event,
40 measured events after five warm-ups per run. It uses the same deterministic
mixed upsert/update/delete workload and 128-byte state padding. Row state and
full journal hashes match exactly in every pair. No source mutation is
performed outside the projection transaction.

Baseline `c83ac010aac4b1a4961fb42fa566b3ec5eb6dd75`, candidate row mutation
code `103f92e7702c7073d13e21d8d39630464cfc7407`. At that revision batched
SQL was implicit; it is now an [explicit opt-in strategy](row-collections.md#mutation-batch-cost)
and the earlier per-row default has been retained. The benchmark harness
selects batch mode explicitly for the candidate. Both compiled implementations
run in the same test process and share the same isolated PostgreSQL instance;
each run uses an independent generation and binding. Apple M3 Max arm64,
Docker Desktop 29.7.2 (10 logical CPUs, about 20.7 GB assigned memory),
PostgreSQL 18.4, Node 24.13.1/npm 11.8.0. No production data is used.

| Mutations/event | Throughput, mutations/s baseline → candidate | Median p95 per event, ms | Median p99 per event, ms | Row-journal SQL statements / 40 events | Harness CPU, ms |
| --------------: | -------------------------------------------: | -----------------------: | -----------------------: | -------------------------------------: | --------------: |
|               1 |                            447 → 481 (1.07×) |              2.44 → 2.24 |              3.06 → 2.31 |                              360 → 320 |     27.9 → 19.9 |
|              20 |                        2,546 → 5,681 (2.23×) |              8.50 → 4.28 |              9.36 → 4.63 |                            1,880 → 320 |     75.7 → 23.7 |
|             100 |                        2,477 → 7,214 (2.91×) |            45.15 → 17.98 |            49.40 → 21.84 |                            8,280 → 320 |    201.1 → 80.5 |

Numbers are medians of the three run-level measurements (p99 of only 40
samples per repeat is a coarse tail, **not** an SLO). The real regression and
benchmark suites passed **5/5** across three files, including mixed mutations,
empty state, JSON null versus tombstones, rollback, grouped SSE and typed
query/lease behavior. The full per-run results and identical fold digests are
in [raw synthetic data](benchmark-results/row-journal-20261227.json).

The improvement comes from one parameterized SQL statement for disjoint row
upserts/deletes and ordered journal entries per mutation batch. The
single-row path avoids a JSON-array conversion; empty batches avoid rewriting
the head revision; retention avoids rewriting the floor when no rows are
pruned. The scope/generation lock, unique entity validation, per-row logical
revision and transaction/inbox/checkpoint boundaries are unchanged.

The SQL statement count is specifically the row-journal handler's client
calls, excluding the outer projection runner's own transaction/checkpoint
queries. The actual row values and journal rows written are unchanged. Median
PostgreSQL WAL insert bytes for the measured phases were 90,152→72,856 (1 row),
785,920→718,496 (20), and 4,002,520→4,061,464 (100): the largest batch did not
reduce WAL bytes in this run. These WAL deltas include the fixture's outer
projection transactions and incidental DB activity, not a per-table storage
measurement. The CPU/RSS snapshots in the raw data are the benchmark Node
process only; they do not measure PostgreSQL, Kafka or total host CPU/memory.
Do not infer a production resource saving percentage from them.

Reproduce against any separately built public baseline commit; the benchmark
loads its self-contained compiled row-journal module. Use an isolated
development fixture only:

```bash
# In a separate baseline checkout: npm ci && npm run build
cp /path/to/baseline/packages/projection-runtime/dist/row-journal.js /tmp/row-journal-baseline.mjs
# In the candidate checkout: npm ci && npm run build
RUN_ROW_BENCHMARK=true \
ROW_BENCHMARK_BASELINE_MODULE=/tmp/row-journal-baseline.mjs \
npx vitest run --no-file-parallelism tests/performance/row-journal-throughput.test.ts
```

The copied module can emit a harmless missing-source-map warning; its
execution and the benchmark remain valid. Sample profiles are bounded; use
repeated fixture runs representative of an intended deployment before setting
performance acceptance thresholds.

## Measured: invocation to first Kafka receipt

The existing [gRPC/CDC test](../tests/performance/cdc-latency.test.ts) now
records an additional monotonic span from the synthetic command client's gRPC
invocation to the first matching `read_committed` Kafka callback, before
parsing. The existing SQL-completion-to-receipt thresholds remain unchanged.
The invoking client and Kafka callback run in the same test process, so this
extra span does not require cross-process wall-clock alignment. It is still a
synthetic gRPC service path, not a production command handler or projection
transaction measurement.

Exact instrumentation revision `597263afabf5d8359402305b4e10a3ef2a97d3da`,
same Apple M3 Max/isolated Docker PostgreSQL 18.4 + Kafka 4.3.1 fixture, default
canonical CDC connector configuration, 200 target events, one event per
append, 128-byte payload padding, 1,000 stream IDs, no injected fault. One
bounded run per concurrency profile; concurrent workers may overshoot the
sample target. Both existing regression checks passed, all expected events
received and zero physical duplicates observed.

| Concurrency | Events | Invocation→Kafka mean / p50 / p95 / p99 (ms) | Commit→Kafka mean / p95 (ms) | Append ACK p95 (ms) | Achieved received events/s |
| ----------: | -----: | -------------------------------------------- | ---------------------------- | ------------------: | -------------------------: |
|           1 |    200 | 23.24 / 22.54 / 36.98 / 42.86                | 20.30 / 33                   |                4.83 |                        272 |
|           4 |    203 | 58.57 / 57.99 / 89.49 / 95.15                | 55.50 / 86                   |                4.55 |                        832 |

The higher-concurrency profile increased throughput but also accumulated a
larger delivery wait. The difference is visible in the commit-to-receipt span;
it is not evidence that the projection SQL changes affect CDC latency. No CDC
configuration or production latency target is changed on the basis of this
single bounded run. Harness CPU/RSS, event counts and full unrounded synthetic
metrics are in [raw results](benchmark-results/cdc-invocation-20261227.json).
Harness resource usage excludes the separately spawned service and database,
Kafka and CDC containers; those service-level CPU/memory costs are unmeasured.
These small samples cannot establish production tails, saturation or resource
SLOs. Repeat with matched hardware, rate, topology and durability settings
before comparing against another implementation.

```bash
RUN_LATENCY=true LATENCY_SAMPLE_COUNT=200 LATENCY_CONCURRENCY=1 \
LATENCY_BATCH_SIZE=1 LATENCY_PAYLOAD_BYTES=128 LATENCY_STREAM_COUNT=1000 \
npx vitest run --no-file-parallelism tests/performance/cdc-latency.test.ts
# Repeat with LATENCY_CONCURRENCY=4.
```

## Matched-rate acceptance and CPU tradeoff

See the [full matched-rate A/B](matched-rate-benchmark.md) for actual gRPC,
Kafka, two shared durable row projections and source rebuild attempts on two
public revisions at the same 20 events/s offered workload. Four comparable
steady windows per revision and a targeted row-handler CPU attribution found
an adverse PostgreSQL CPU signal despite fewer query calls and favorable
throughput in some isolated profiles. This reference has not passed a uniform
latency/resource savings gate. The raw fixture measurements, limitations and
remaining PostgreSQL CPU investigation are explicit there.
