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
- At this historical revision, generation rebuild/catch-up and snapshot/SSE
  were not validated. Later exact-revision results follow below.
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

## Transactional snapshot + SSE reference

Tested implementation `76fdc6ee9b8f5b94e8c77b1781f525d8d4fa5d80` on Apple Silicon:
Node 24.13.1, npm 11.8.0, Docker Desktop 29.7.2 (Linux/arm64), PostgreSQL
18.4-bookworm. Build passed.

```bash
RUN_INTEGRATION=true npx vitest run --no-file-parallelism tests/integration/snapshot-feed.test.ts
```

**1/1 real PostgreSQL test passed**, 2.04 seconds total (1.52 seconds test).
Using the actual projection transaction runner, the test verified rollback
after feed mutation (snapshot and checkpoint unchanged), two concurrent
partition writers publishing quantities 2 then 3 in revision order, duplicate
delivery leaving the snapshot unchanged, resync for expired or wrong-scope
cursors, no changes after the current cursor, a building generation invisible
to feed reads, and activation invalidating the old generation cursor with a
new snapshot. Existing Docker inventory (15 containers, six running, 29
volumes, three networks) was unchanged; temporary fixture resources were
removed. No production state or private LMS material was used.

The Node HTTP contract test (`tests/unit/snapshot-feed-http.test.ts`) uses a
real listening HTTP server with a test reader. It verifies authentication,
scope denial, a snapshot response, resync, Last-Event-ID precedence, capacity
restraint, SSE framing and revocation during an active stream. Together the PostgreSQL and HTTP tests establish the reference components
separately. The actual runnable end-to-end demo was validated subsequently;
see below. Neither scenario is a high-fanout or production load test.

## Fresh independent checkout acceptance

A separate clean clone of exact `76fdc6ee9b8f5b94e8c77b1781f525d8d4fa5d80`
completed `npm ci` from the lockfile (network was needed for an uncached
dependency), `npm run build`, `npm run test:unit` (**78/78**, 20 files),
`npm run demo:inventory`, `npm run lint`, `npm run format`, and
`npm run test:json-schema-compat`. Working tree remained clean. The inventory
demo returned quantities 10/4/6 and 5/2/3, suppressed duplicate delivery and
reported `replayMatches: true`. Cloud Node was 24.24.0 and npm 11.21.3; the
repository pins Node 24.18.0. npm warned that dependency lifecycle scripts
were restricted in the cloud environment. This clean-checkout run therefore
validates standalone workspace build, unit behaviour and the Docker-free
example, not real Kafka/CDC functionality; the separately recorded Mac
integration runs provide the relevant runtime evidence.

## Runnable inventory SSE demo: real executable, HTTP and PostgreSQL

Exact revision `05b8d923b5f4a6ddf3b9a0263c953eb3094964ed`: Apple Silicon Mac,
Node 24.13.1, npm 11.8.0, Docker Desktop 29.7.2 (Linux/arm64), PostgreSQL
18.4-bookworm. Build passed.

```bash
npm run build
RUN_INTEGRATION=true npx vitest run --no-file-parallelism tests/integration/inventory-feed-demo.test.ts
```

**1/1 test passed**, 3.60 seconds total (3.09 seconds test). The fixture cloned
its ephemeral migrated database; the test launched the actual built
`examples/inventory/dist/feed-demo.js` child process and used the actual
loopback HTTP API. It read the initial database-backed snapshot, streamed the
second event, disconnected before the third, reconnected using Last-Event-ID
(which took precedence over an older query cursor), recovered the missed
third event, then received the fourth. The final quantities were 10/4/6 and
5/2/3; the final HTTP snapshot matched the streamed state and cursor exactly,
and the child exited with status 0. The existing Docker resources were
unchanged (15 containers, six running, 29 volumes, three networks) and
temporary resources removed. This is a real local demo smoke, not a production
process-crash, concurrent client load or latency test.

The independent cloud checkout also fast-forwarded to this exact revision,
passed full `npm test` (78 passing, 106 integration/performance cases skipped;
20 passing files, 25 skipped) and `git diff --check` against the original
public baseline. The working tree was clean.

## Release boundaries and recommended follow-up

- This is a standalone Git repository workspace with private npm packages,
  not a published npm distribution. A registry release would require a public
  package API/export and versioning strategy, dependency and license review,
  a package-content audit, and clean consumer install tests.
- Full suite on pinned Node and deployment-like infrastructure, dependency
  vulnerability triage, multi-partition concurrent append/cutover fault
  injection, measured cutover pause and historical fold throughput remain
  necessary before production guarantees. The existing targeted fixtures
  and timings are not an SLO or a throughput benchmark.
- Snapshot feed uses bounded full replacement states and polling. Benchmark
  fanout, polling load, retention and client drain before deploying at scale;
  production authorization, transport security, rate limits, generation
  cleanup/rollback and app-specific read model routing remain integration
  responsibilities.

## Incremental row journals and grouped SSE

Exact standalone revision `0b84662f03a795d63a2fc8c500f3953ee6209b03` ran on
Apple Silicon Mac, Node 24.13.1, npm 11.8.0, Docker Desktop 29.7.2 (Linux/arm64),
PostgreSQL 18.4. Build passed.

```bash
npm run build
RUN_INTEGRATION=true npx vitest run --no-file-parallelism tests/integration/row-journal.test.ts
```

**2/2 real integration tests passed**, 2.27 seconds total (1.73 seconds tests).
Verified stable paged snapshots across concurrent updates, empty revision-zero
snapshot, maximum snapshot row refusal, atomic rollback and unchanged
checkpoint, contiguous upsert/tombstone journal, duplicate suppression,
wrong-scope/expired/retired-generation resync and hard retention lease
invalidation. The actual localhost HTTP grouped stream delivered real database
changes and independently resumed each subscription after disconnect. All
existing Docker resources were unchanged: 15 containers (six running), 29
volumes, three networks, and temporary fixtures cleaned. Cloud full test suite
at this milestone passed 79 tests with 108 integration/performance cases
skipped; build, lint, format and schema checks passed. This does not establish
production fanout, a throughput/latency SLO or an online no-write-pause switch.

## Integrated versioning, typed query, direct source and Kafka delivery

Exact integrated revision `5a98c095bce05607dcfd69f78a2ea0a07e2c5801` ran on
Apple Silicon Mac, Node 24.13.1, npm 11.8.0, Docker Desktop 29.7.2 (Linux/arm64),
PostgreSQL 18.4 and Kafka 4.3.1. Build passed.

```bash
npm run build
RUN_INTEGRATION=true npx vitest run --no-file-parallelism \
  tests/integration/row-query.test.ts \
  tests/integration/aggregate-versioning.test.ts \
  tests/integration/source-manifest.test.ts \
  tests/integration/shared-kafka-dispatch.test.ts \
  tests/integration/replay-coordinator.test.ts
```

**7/7 real integration tests across 5 files passed**, 92.29 seconds total
(89.93 seconds tests). The tests exercised:

- Numeric sort and typed predicate/selection, scope checks, revision-fenced
  pagination, snapshot lease release and retention maintenance.
- Explicit aggregate save/publication lifecycle, stale plan conflict, exact
  append retry and deterministic reconstruction of immutable published history.
- Fixed source-manifest visibility of committed rows, a lower allocation
  number committing after capture, resumable checkpoint and transactional
  once-only readiness hook.
- Multiple independently durable typed projection targets behind one Kafka
  consumer, partial failure retry without advancing another target, and
  transport epoch/membership fences.
- The previous actual replay connector, all 24 barriers, refusal of incomplete
  commit evidence and fenced activation.

The original Docker inventories were exactly preserved (15 containers,
including six running, 29 volumes and three networks). Temporary fixture
resources were removed. The combined cloud run passed 91 tests with 112
integration/performance cases skipped, plus build and lint. These are
functional test fixture results, not production throughput, zero-downtime,
or global cross-stream commit-order measurements.

## Final integrated runtime and native browser validation

Exact runtime revision `cac2bcb27ad2a3a58d87220e6d72ccccbb00452e` ran on Apple
Silicon Mac, Node 24.13.1, npm 11.8.0, Docker Desktop 29.7.2 (Linux/arm64),
PostgreSQL 18.4, Kafka 4.3.1 and Chrome 159.0.8154.113 arm64. Locked dependency
installation and build passed (Node pin warning; npm audit continued to report
25 existing dependency findings). The following exact commands passed:

```bash
npm run build
RUN_INTEGRATION=true npx vitest run --no-file-parallelism \
  tests/integration/row-query.test.ts \
  tests/integration/row-journal.test.ts \
  tests/integration/source-manifest-activation.test.ts \
  tests/integration/shared-kafka-dispatch.test.ts \
  tests/integration/replay-coordinator.test.ts
RUN_BROWSER_INTEGRATION=true CHROMIUM_PATH=/path/to/installed/chrome \
  npx vitest run tests/integration/row-replica-browser.test.ts
```

**9/9 real PostgreSQL/Kafka cases across 5 files passed**, 179.45 seconds total
(176.54 seconds tests). Included direct source activation's refusal of
incomplete/stale/forged proof and its successful atomically seeded transport
identity and live offsets; real shared Kafka delivery refused to acknowledge a
permanently failing member and did not dispatch subsequent work before repair;
row snapshot/query/grouped stream behavior and existing replay coordinator
barrier regressions continued passing.

**1/1 actual Chrome IndexedDB/browser smoke passed**, 1.31 seconds total
(1.17 seconds test). It used a fresh ephemeral headless profile and local
synthetic HTTP server, persisted and reopened data, verified rollback,
duplicate concurrency, grouped cursor reconnect and stale-handle logout
revocation. The temporary browser process and profile were removed. Combined
with the real PostgreSQL grouped HTTP tests, this verifies the server and
browser protocol components. It is not a production browser-to-database load
or multi-tab network-leadership test. The original Docker resource inventories
were unchanged: 15 containers (six active), 29 volumes, three networks.

Cloud full test suite at this exact runtime revision: **107 passed**, 115
integration/browser/performance cases skipped; build, lint, formatting and
schema checks passed. The independent clean Git checkout of
`1dc5124cd77150f187d19ee320bf1e9370a20538` (four documentation files changed
since the runtime revision) passed locked `npm ci`, build, the same **107/115**
full-suite counts, deterministic inventory demo (duplicate suppressed,
`replayMatches: true`, 10/4/6 and 5/2/3), lint, formatting, schema and diff
checks. The working tree remained clean. Cloud Node 24.24.0/npm 11.21.3 differs
from the repository-pinned Node 24.18.0; no exact-runtime or production SLO is
claimed.

## Nonpublishing external SDK consumer smoke (historical baseline)

This section records the original proof of feasibility. For the current
actual-manifest acceptance gate, see [private distribution preview](distribution.md).

The exact source workspace packages remain intentionally private without
formal package versions. `npm pack --dry-run --json` on the actual SDK and
row-replica manifests rejects them with `Invalid package, must have name and
version`. This repository is a **buildable Git workspace**, not an existing
installable npm release.

Two bounded compatibility checks against the clean checkout passed:

1. A separate non-workspace Node/TypeScript consumer linked to the built Git
   package directories typechecked and ran public imports from contracts,
   aggregate SDK and row replica. It prepared a typed aggregate append plan and
   applied/read a synthetic row via the replica API.
2. Temporary staged copies of the same compiled SDK, contracts and row-replica
   JS/declarations used explicitly private placeholder `0.0.0-local-smoke`
   versions and `dist` exports. All dependency tarballs (locked Zod 4.4.3,
   Node types and undici types) were supplied locally, an offline consumer
   install generated a lockfile, strict consumer typecheck/runtime smoke and
   `npm ls --depth=0` passed. This tests package-boundary feasibility, not a
   release or a permanent change to package names/versions/exports.

At the tested baseline, the local consumer test tool reproduced that staged
smoke. The current `npm run test:local-consumer` instead validates all seven
actual private manifests and compiled exports. The tool still creates and
removes only its own temporary directory and never publishes. Dependency,
security, license and production release review remain separate work.

## Terminal Kafka callback fence regression

The full GitHub Actions run [52149237227](https://github.com/floinay/event-store/actions/runs/52149237227)
for `a9854d8484a052d77d2e50c1b4bef52e4ae9f653` failed the `pr-full` job 161256012793. Its `pr-full-results` JSON artifact (17992877965) reported a
single failed assertion in `kafka-replay-batch.test.ts`: the durable checkpoint
observed after the simulated post-commit crash was 66, equal to the end of the
preloaded wave, instead of less than 66. The other three CI jobs passed.

The adapter previously rethrew terminal control errors from an individual
Kafka callback without latching the consumer lifecycle. A Kafka client may
dispatch subsequent callbacks after a rejection; a terminal crash or generation
fence must stop the adapter instance. The callback wrapper now aborts that
instance's lifecycle and pauses the current partition before rethrowing those
terminal errors. Every later callback checks the latch before processing.
Ordinary assignment revocation/rebalance errors retain their independent
control path and do not latch the consumer.

The strengthened regression records the exact selected committed batch end,
checks the paused partition and that Kafka's committed group offset remains
behind the durable checkpoint, then appends eight additional synthetic events
**after** the terminal failure. This guarantees a pending tail regardless of
how the broker grouped the preloaded records. It checks that neither the
checkpoint nor materialized rows advance while the failed adapter exists,
then restarts and verifies all 72 expected events in order, without the
aborted transaction or duplicate effects. It retains the earlier failed-batch
rollback and real read-committed transaction-gap assertions.

Exact code revision `9535e9a6c3fa623cfa63fed8da13e4b2c466a684` on Apple Silicon
Mac, Node 24.13.1, npm 11.8.0, Docker Desktop 29.7.2, PostgreSQL 18.4 and
Kafka 4.3.1:

```bash
npm run build
npm run lint
RUN_INTEGRATION=true npx vitest run --no-file-parallelism \
  tests/integration/kafka-replay-batch.test.ts \
  tests/integration/consumer-kafka-crash-recovery.test.ts \
  -t 'falls back after a failed batch|restarts safely after'
```

**9/9 tests passed**, across two files (11 other cases skipped), duration
209.23 seconds (208.00 seconds tests). The batch regression and all eight
simulated crash boundaries passed. The original Docker inventories (15
containers, six running, 29 volumes, three networks) were exactly preserved;
the fixture resource reaper removed itself after the test runner exited.
This is targeted fault-path validation, not a substitute for a new complete
CI run or a production performance claim.
