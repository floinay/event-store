# Benchmark methodology

## Define the spans first

A useful benchmark reports the measurement boundary explicitly. These spans
answer different questions.

| Span                           | Start and end                                                                  | Existing coverage                                                                |
| ------------------------------ | ------------------------------------------------------------------------------ | -------------------------------------------------------------------------------- |
| Durable append ACK             | Client invocation to Event Store ACK                                           | CDC latency test and direct PostgreSQL append benchmark (different entry points) |
| Commit observation to consumer | Event Store's SQL-completion timestamp to Kafka callback entry, before parsing | CDC latency test                                                                 |
| Command to consumer            | Command client invocation to first matching Kafka callback                     | Proposed separate measurement                                                    |
| Consumer to read-model commit  | Consumer receive to durable projection transaction commit                      | Transaction metrics exist; proposed matched-event distribution                   |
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
