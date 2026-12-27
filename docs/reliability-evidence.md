# Reliability validation

## Targeted local integration run, 2026-12-27

Tested commit: `ca15e188188ac76141125595588caff3cf016130` (clean
checkout). This is a development integration run, not a load benchmark or a
production SLO. The subsequent documentation-only change does not alter
the source or tests that were exercised.

Environment:

- Apple Silicon macOS host, arm64.
- Docker Desktop engine 29.7.2, Linux/aarch64, 10 assigned CPUs, about 19.3 GiB RAM.
- Node v24.13.1, npm 11.8.0. The repository pins Node 24.18.0; the run used
  the already installed older patch version and npm emitted an engine warning.
- Testcontainers with the isolated PostgreSQL `18.4-bookworm`, Apache Kafka
  `4.3.1` and fixture-built Debezium Connect `3.6.0.Final` containers.
  PostgreSQL-only test used only its required database fixture.

Prerequisites and commands (run from the tested checkout):

```bash
npm ci
npm run build
RUN_INTEGRATION=true ./node_modules/.bin/vitest run --no-file-parallelism \
  tests/integration/projection-transaction.test.ts \
  -t 'commits a bounded replay batch atomically and resumes after commit' --reporter=verbose
RUN_INTEGRATION=true ./node_modules/.bin/vitest run --no-file-parallelism \
  tests/integration/consumer-kafka-crash-recovery.test.ts \
  -t 'recovers after a real process SIGKILL' --reporter=verbose
```

| Test source                                                                                         | Selected outcome        | Other tests in file                     |
| --------------------------------------------------------------------------------------------------- | ----------------------- | --------------------------------------- |
| [PostgreSQL batch transaction](../tests/integration/projection-transaction.test.ts)                 | 1 passed, zero failures | 6 intentionally skipped by name filter  |
| [Kafka consumer process crash recovery](../tests/integration/consumer-kafka-crash-recovery.test.ts) | 8 passed, zero failures | 11 intentionally skipped by name filter |

The PostgreSQL batch test verifies that a later handler failure rolls back
earlier model writes, inbox rows and checkpoint; a simulated crash after
commit leaves durable progress; re-delivery does not reapply mutations.
The test body took 34 ms in this run; total command was 25.77 seconds with
fixture startup. Do not use the test body timing as a throughput measurement.

The Kafka test uses real separate worker processes and kills each one with
SIGKILL at the named crash boundary. All eight selected cases passed:

1. After Kafka poll.
2. Before database connection.
3. After inbox insert.
4. After read-model mutation.
5. After checkpoint update.
6. After database commit.
7. Before Kafka offset commit.
8. After Kafka offset commit.

The fixture-and-test command took 392.16 seconds, including first-use
container setup and consumer group recovery. This is a test-run duration,
not a recovery-time SLO. At the tested revision the underlying Kafka runner processed a single
record per database transaction; those SIGKILL results do not validate
the subsequently added opt-in batched Kafka replay worker.

The selected tests left the original Docker resources intact. The temporary
test containers, volumes and networks created by this run were gone after
test cleanup. No other Docker resources were stopped or pruned.

## Limits and next checks

- The run does not exercise every integration or performance scenario in the
  repository, nor does it benchmark batch throughput versus one-record
  processing.
- The new database batch test uses a synthetic committed range and a
  simulated post-commit crash; it does not substitute for a dedicated
  replay worker test with real Kafka process termination during a batch.
- The complete online generation rebuild/catch-up, client snapshot and SSE
  live API remain proposed features, not validated outcomes.
- Re-run the full reliability and performance suite on the project's pinned
  Node version and deployment-like infrastructure before release.
- npm audit printed 25 dependency findings (15 moderate, 8 high, 2 critical);
  no dependency changes or audit remediations were made in this run. Review
  actual production reachability and update dependencies before public
  release; the audit counts are specific to this lockfile and scan.

## Opt-in Kafka replay adapter integration, 2026-12-27

Tested commit: `b50a72e99be7a447cf594b4e4b6447714ce75bbe` (clean
checkout). Reused the same isolated Apple Silicon macOS development
environment, Docker 29.7.2 Linux/aarch64, Node v24.13.1/npm 11.8.0 and the
PostgreSQL, Kafka and Debezium fixture versions listed above. The earlier
`npm ci` installation was reused; the lockfile was unchanged.

```bash
npm run build
RUN_INTEGRATION=true ./node_modules/.bin/vitest run --no-file-parallelism \
  tests/integration/kafka-replay-batch.test.ts --reporter=verbose
```

**Result: 1 selected test passed, zero failures.** The scenario took
19.339 seconds; the full command took 66.24 seconds including fixture
startup. These durations are not throughput or production latency metrics.

The [test](../tests/integration/kafka-replay-batch.test.ts) exercised the
actual opt-in Kafka adapter against a dedicated one-partition test topic
with two 32-event waves and an intervening aborted Kafka transaction:

- Verified that the real consumer called `processBatch()`.
- Injected a failure in a later batch handler after a read-model insert.
  Batch rollback followed by individual-record fallback produced the first
  32 expected rows exactly once and in order.
- Created a real physical offset gap using an aborted Kafka transaction.
  The read-committed adapter processed subsequent visible records without
  delivering the aborted event.
- Injected a simulated process-termination error after a committed replay
  batch; restarted using the same generation and group, verifying durable
  checkpoint advancement and exactly the 64 expected records in order.
- Verified zero recorded poison failures and that the generation remained
  building. Retired it only in the test database and verified that the
  replay worker refused startup thereafter.

The original Docker containers, volumes and networks were unchanged, and
the temporary fixture resources were removed by test cleanup. This is an
integration test of batch processing and restart; the injected termination
is not a real SIGKILL and does not replace a future process-crash test of
the batched adapter. The earlier eight-case SIGKILL suite ran against
`ca15e188`, before this adapter refactor; it was not rerun for
`b50a72e`. The full cloud test command at `b50a72e` passed 77 tests with
104 integration/performance tests skipped; build, lint, formatting and
JSON schema compatibility also passed.

No replay generation was activated in a live system. This scenario does
not establish a verified 24-partition historical fold, online cutover,
snapshot/SSE guarantees or batch-throughput improvements.

## Fenced replay-to-live coordinator (real connector)

Tested exact commit `4ff19e282d00b848045a625373d61085dc7b08cc` on Apple Silicon
Mac using Docker Desktop 29.7.2, PostgreSQL 18.4, Kafka 4.3.1, CDC fixture and
Node 24.13.1. Build passed.

```bash
npm run build
RUN_INTEGRATION=true npx vitest run --no-file-parallelism tests/integration/replay-coordinator.test.ts
```

**3/3 cases passed**, 63.64 seconds total (63.10 seconds tests). Verified the
coordinator rejected observer/forged barrier rows without a durable model
transaction, partition-key mapping of all 24 barriers, rejection of the wrong
Kafka consumer group, successful canonical replay-worker activation, and
equality of the live model checksum with the authoritative fold after new
events. Existing Docker inventories (15 containers, 29 volumes, 3 networks,
6 running containers) were unchanged; fixture resources were cleaned.
This is a bounded write-pause fixture, not proof of zero-downtime operation,
production data throughput or a latency SLO. Concurrent workload/fault
validation of the full cutover is still separate from this test.
