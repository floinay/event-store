# Architecture and guarantees

This is a reference implementation, not a guarantee that every workload or
deployment is production-ready. The diagrams describe current source-backed
architecture and identify application responsibilities and test boundaries.

## Current write and delivery path

```mermaid
sequenceDiagram
    participant C as Command client
    participant S as Event Store service
    participant P as PostgreSQL
    participant D as Debezium
    participant K as Kafka
    participant R as Projection runner
    C->>S: Append events + request ID + expected revision
    S->>P: Append function
    Note over P: Validate revision and request, write canonical events atomically
    P-->>S: SQL statement completed
    S-->>C: Durable append acknowledgement
    P-->>D: Logical replication
    D-->>K: Canonical event envelope
    K-->>R: At-least-once delivery
    R->>P: Begin projection transaction
    Note over P: Inbox + handler's read-model writes + checkpoint
    R->>P: Commit
    R-->>K: Commit next offset
```

The append acknowledgement, CDC receipt, projection commit and an eventual UI
update are separate milestones. A consumer can see an event before the appending
client receives its acknowledgement; their ordering is not a business guarantee.

### Terminology at the boundaries

| Concept                | Meaning in this repository                                                       | Not the same as                              |
| ---------------------- | -------------------------------------------------------------------------------- | -------------------------------------------- |
| Optimistic concurrency | Expected stream revision prevents appending using an obsolete aggregate state    | An inbox or Kafka offset                     |
| Append idempotency     | The same request can be retried without appending its events again               | Deduplicating projection side effects        |
| Atomicity              | Writes made by a transaction succeed together or roll back together              | At-least-once transport                      |
| Projection inbox       | Unique event ID plus immutable-envelope digest in the projection generation      | A guarantee that a message arrives only once |
| Checkpoint             | Next Kafka partition offset recorded in the same transaction as the model update | Aggregate revision or a global event number  |
| At-least-once delivery | Consumers can receive a committed event more than once                           | End-to-end exactly-once execution            |

The allocation identifier `eventNumber` is not a global commit-order cursor.
Transactions can allocate numbers and commit in a different order. Ordering
inside a stream comes from `streamRevision` and a stable Kafka partition key.

## Crash boundaries

```mermaid
flowchart TD
    A[Receive Kafka record] --> B[Begin DB transaction]
    B --> C[Deduplicate immutable event ID]
    C --> D[Update read model]
    D --> E[Save next partition checkpoint]
    E --> F[Commit transaction]
    F --> G[Commit Kafka offset]
    C -. failure .-> H[Rollback]
    D -. failure .-> H
    E -. failure .-> H
    F -. crash before offset commit .-> I[Record may be redelivered]
    I --> C
    H --> J[Retry same record]
    J --> B
```

The projection transaction is implemented by
[`ProjectionTransactionRunner`](../packages/projection-runtime/src/index.ts).
[`KafkaProjectionRunner`](../packages/projection-runtime/src/kafka.ts) uses
manual offset commits and aligns its consumer against durable PostgreSQL
checkpoints on partition assignment. The integration tests exercise both a
rollback and a crash after a successful commit. Exactly-once projection effects
are scoped to the writes and inbox recorded in the **same** database transaction;
an external email, network call or other independent side effect is not covered.

PostgreSQL retains the durable event history. Kafka retention and Kafka offsets
must never be treated as the permanent recovery authority. Delivery fencing and
reconciliation can prevent normal appends from reopening until delivery is
verified on the current PostgreSQL promotion timeline. See
[replay tooling](../tools/replay/README.md) for the public recovery mechanism.

## Bounded replay transactions

The projection transaction runner now exposes
[`processBatch(records, apply, options)`](../packages/projection-runtime/src/index.ts)
for replay workers. It shares envelope validation, inbox deduplication,
upcasting and transaction/abort handling with single-record `process()`.
The live [Kafka adapter](../packages/projection-runtime/src/kafka.ts)
still calls `process()` by default. Its explicit `replayBatch` option now
uses the bounded batch path for eligible records on a dedicated replay topic.

```mermaid
sequenceDiagram
    participant W as Replay worker (one partition)
    participant R as ProjectionTransactionRunner
    participant P as PostgreSQL
    W->>R: processBatch(records 100..102)
    R->>R: Validate range, envelope and headers
    R->>P: BEGIN
    R->>P: Lock generation/partition checkpoint
    Note over R,P: expected next offset = 100
    loop Each record, in offset order
        R->>P: Insert inbox or verify duplicate hash
        opt New business event
            R->>P: Handler writes generation-specific model
        end
    end
    alt All records succeed
        R->>P: Advance checkpoint to 103
        R->>P: COMMIT
        R-->>W: durable nextOffset=103
        Note over W: Only now commit transport offset
    else Handler or DB operation fails before commit
        R->>P: ROLLBACK
        R-->>W: Error; retry same range
    end
```

- Each batch must be nonempty, within the configured bound (default 128,
  maximum 1,000 records), and contain consecutive physical offsets from one
  topic partition. The bound limits record count, not payload bytes; callers
  should also budget bytes and transaction duration.
- Initialize the checkpoint with
  [`ProjectionCheckpointStore.ensureAtLowWatermark()`](../packages/projection-runtime/src/index.ts)
  using a verified start position. Missing checkpoints and offset gaps fail
  closed. Physical Kafka gaps require separate proof at the transport layer;
  the batch API deliberately never guesses that a gap is safe.
- The checkpoint is locked once. The inbox and all read-model writes use
  the same transaction. A failed later handler rolls back earlier writes.
  Committed prefixes are skipped on retry; an identical event ID at a new
  offset is verified by hash and does not invoke the handler again.
- The caller owns generation-specific model tables, source selection, reading
  consecutive batches, committing the returned durable offset, and any
  transport-specific gap handling. Only transactional database side effects
  are covered.
- `eventNumber` remains an allocation identifier, not a safe global
  snapshot cursor. This API consumes transport offsets, not a direct SQL
  query ordered by event number.

Example for a worker that has already verified the retained start position and
read one consecutive batch from the replay topic:

```ts
const checkpoints = new ProjectionCheckpointStore(pool, identity);
await checkpoints.ensureAtLowWatermark(topic, partition, verifiedStartOffset);

const runner = new ProjectionTransactionRunner(pool, identity, transform);
const result = await runner.processBatch(records, apply, {
  maxRecords: 128,
  transactionTimeoutMs: 10_000,
});
await consumer.commit(topic, partition, result.nextOffset);
```

The example assumes an established transport adapter and generation; it is not
a standalone replay command. If the offset commit fails after PostgreSQL has
committed, re-read from the durable checkpoint on assignment, as the existing
Kafka adapter does.

See the [transaction-double unit tests](../tests/unit/projection-batch.test.ts)
and the [real PostgreSQL transaction tests](../tests/integration/projection-transaction.test.ts).
The batch integration test passed in a real PostgreSQL container on the
tested code revision; the existing eight-case Kafka process-crash suite
also passed. See [reliability evidence](reliability-evidence.md) for exact
revision, environment and limits. No throughput improvement is claimed
without a comparative benchmark.

### Kafka replay worker mode

[`KafkaProjectionRunner`](../packages/projection-runtime/src/kafka.ts) uses
the same read-committed consumer, existing assignment alignment, heartbeat
and revocation handling for both modes. Its
[replay-batching helpers](../packages/projection-runtime/src/replay-batching.ts)
select a dense prefix at the durable checkpoint; **they never treat an
allocated Event Store event number, Kafka high watermark or a missing
physical offset as proof of historical completeness**.

```mermaid
flowchart TD
    A[Read-committed Kafka eachBatch] --> B[Read durable partition checkpoint]
    B --> C{Record offset}
    C -->|Below checkpoint| DUP[Resolve already committed record]
    C -->|Ahead| GAP[Existing low-watermark check and reseek proof]
    GAP --> ONE[Individual transaction]
    C -->|Equal| D{Opt-in and dense prefix of at least two}
    D -->|No| ONE
    D -->|Yes| E[Lock building generation and checkpoint]
    E --> F[Atomic inbox and read-model batch]
    F -->|Commit| ACK[Commit durable next Kafka offset]
    F -->|Ordinary processing error| RETRY[Re-read checkpoint and disable batching for this fetched batch]
    RETRY --> ONE
    F -->|Crash, revocation or invalid generation| STOP[Stop processing]
    ONE -->|Commit| ACK
    ONE -->|Repeated business failure| DLQ[Existing bounded retry and pause flow]
    ACK -->|Transport commit fails| RESUME[Retry commit; resume from durable checkpoint]
    ACK -->|Success| B
```

- Only dense records from the current Kafka partition are submitted together.
  The configurable count limit is 128 by default, at most 1,000. The sum of
  key and value bytes is bounded by 16 MiB by default, at most 64 MiB;
  headers are not included. A missing key/value, gap or over-budget record
  remains on the existing individual-record path. One oversized message
  therefore does not become a multi-record transaction.
- On first use the replay checkpoint must begin at physical offset 0. If
  retention has already removed the beginning of that dedicated topic,
  initialization fails rather than silently truncating the new generation.
  Existing checkpoints are still checked against the current low watermark.
- Replay startup requires matching runner/checkpoint identities and a
  building generation. Both batch and individual replay transactions lock
  the generation row `FOR SHARE`, recheck its status, then lock the
  partition checkpoint. Different partitions can hold shared generation
  locks concurrently. A status update cannot race an in-flight replay
  transaction; the next attempted write refuses a non-building generation.
  The application must route all model writes by generation.
- An ordinary processing failure does not identify a particular poison event.
  The adapter restarts from the durable checkpoint and handles the rest of
  that fetched batch through individual retries, failure reporting and
  partition pause. This also handles an indeterminate database-commit
  response: committed records are skipped/deduplicated. Offset-commit
  failures use the existing retry boundary **after** the durable commit, never
  the business-event DLQ.
- A read-committed control/aborted-record gap is still handled by the original
  low-watermark/reseek proof followed by an individual transaction. No batch
  crosses a gap. This is not a global ordering guarantee across partitions.

Usage on a dedicated replay topic and group, after creating the building
generation with the existing coordinator:

```ts
const worker = new KafkaProjectionRunner(
  {
    brokers,
    topic: replayTopicName(replayId),
    groupId: replayGroupId,
    replayBatch: { maxRecords: 128, maxPayloadBytes: 16 * 1024 * 1024 },
  },
  new ProjectionTransactionRunner(pool, identity, transform),
  apply,
  new ProjectionCheckpointStore(pool, identity),
  new ProjectionFailureReporter(pool, identity),
);
const consumer = await worker.start();
// Disconnect this replay consumer when the workflow hands off or fails.
```

Use a unique replay topic and the stable `replayConsumerGroupId(identity)` for each rebuild run. Never reuse a topic
name with different contents under the same generation/checkpoint. Projection
handlers must restrict their transactional model writes to this generation.
Read-model barrier recording/reconciliation and activation are not performed
by this worker; the coordinator's independent verification remains necessary.
See the fenced replay-to-live handoff below for the coordinator proof and its write-pause boundary.

See the [batch selection and failure-routing unit tests](../tests/unit/replay-batching.test.ts)
and [Kafka adapter integration test](../tests/integration/kafka-replay-batch.test.ts).
The integration test uses synthetic preloaded records, a failed batch,
an actual aborted transaction gap, simulated termination after a committed
batch, then restart. It passed on the tested replay adapter revision. It is
distinct from the earlier eight-case single-record SIGKILL test; see
[reliability evidence](reliability-evidence.md) for the exact revisions and
limitations.

## Rebuilding and live views

The runtime includes inboxes, checkpoints, schema upcasting, generation records
and the bounded batch API above. The existing
[ReplayCoordinator](../tools/replay/src/index.ts) creates a building generation
and a temporary replay connector, checks 24 partition barriers, verified
consumer lag and full-fold checksum, and updates generation statuses in one
transaction. See its [operator workflow](../tools/replay/README.md).
The source and generation fences protect the proof and seed live offsets. The
application must supply a valid independent full-fold checksum and lifecycle
policy. The snapshot feed reference below resolves the active generation and
provides durable scope-local snapshots and SSE updates.

```mermaid
flowchart LR
    P[(Durable event history)] --> RR[Historical rebuild]
    P --> D[CDC]
    D --> K[Kafka]
    K --> L[Live projection worker]
    RR --> B[(Building generation)]
    L --> A[(Active generation)]
    B --> V{Catch-up and verify}
    V -->|Atomic switch| A
    A --> API[Snapshot and change feed API]
    API -->|Snapshot + cursor| UI[Browser read model]
    API -->|SSE updates| UI
```

### Rebuild requirements

- Select relevant event types using an authoritative, safe scan boundary rather
  than assuming an allocated event number is a commit-order cursor. Existing
  replay tooling uses a dedicated connector and partition barriers.
- Make replay deterministic; use bounded transactional batches. A failed batch
  must not expose partial read-model state or advance its checkpoint. The
  batch transaction primitive and opt-in Kafka replay worker above implement
  that boundary when consuming a dedicated replay topic.
- Continue to ingest live changes while a replacement generation builds. Define
  how history/live overlap is deduplicated and how catch-up is verified.
- Do not switch the active generation until it is complete and consistent; retain
  the old generation long enough for rollback. Discover stale clients and force a
  fresh snapshot when their generation is no longer available.

### Snapshot and SSE requirements

- One coherent snapshot with an opaque cursor identifying the generation and
  durable change-log position. Capture changes transactionally with the read
  model or provide an equivalent durable change recovery mechanism.
- A subscription resumes from that cursor. Updates carry stable IDs and can be
  applied idempotently. If a cursor expires, the server requires a new snapshot;
  it does not guess which updates were missed.
- Enforce authorization both on snapshot and subscription; scope subscriptions
  to the intended dataset. Bound client queues and disconnect slow clients.
- Reconnect, duplicate delivery and atomic generation change must be tested
  end-to-end, including an update occurring between snapshot and subscription.

Use a synthetic inventory example with `StockReceived` and `StockReserved`
events. This is sufficient to demonstrate optimistic concurrency, duplicate-safe
projection effects, replay, filtered live changes and a browser dashboard without
introducing application-specific business code.

## Source-to-test map

- Durable append/revision/idempotency: `packages/postgres-store`,
  `tests/sql-contract/append.test.ts`, `tests/sql-contract/concurrency.test.ts`.
- Projection atomicity: `tests/integration/projection-transaction.test.ts`.
- Recovery/replay: `tests/integration/projection-recovery.test.ts`,
  `tests/integration/consumer-kafka-crash-recovery.test.ts`,
  `tests/integration/consumer-postgres-recovery.test.ts`,
  `tests/integration/replay-coordinator.test.ts`.
- Bounded replay transaction: `tests/unit/projection-batch.test.ts`,
  `tests/integration/projection-transaction.test.ts`. See
  [validation results](reliability-evidence.md).
- Kafka replay worker mode: `tests/unit/replay-batching.test.ts`,
  `tests/integration/kafka-replay-batch.test.ts`.
- Fenced historical rebuild/cutover: `tests/integration/replay-coordinator.test.ts`.
- Snapshot feed: `tests/integration/snapshot-feed.test.ts` and `tests/unit/snapshot-feed-http.test.ts`.
- Measurements: [benchmark methodology](benchmarks.md).

## Fenced replay-to-live handoff

The [replay coordinator](../tools/replay/src/index.ts) reconstructs barrier
proof from canonical event hashes, committed inbox rows and checkpoint
positions (not an observer). A stable replay group must have committed all 24
barrier offsets. The fenced activation checks complete event-ID/hash
reconciliation and independent checksums before setting the active generation
and creating live checkpoints. The live consumer starts from those persisted
positions and deduplicates overlapping events. This is a bounded write pause;
operator read routing and worker lifecycle remain explicit.

```mermaid
sequenceDiagram
    participant V as Replay coordinator
    participant P as PostgreSQL
    participant K as Kafka
    participant W as Replay worker
    participant L as New live worker
    W->>P: Model + inbox + checkpoint (one transaction)
    W->>K: Commit consumed offsets
    V->>P: Lock source + generation
    V->>P: Reconcile canonical event IDs, hashes and barriers
    V->>K: Verify group offsets and capture live low watermarks
    V->>P: Seed checkpoints + activate generation (atomic)
    Note over W: Building-generation fence rejects further mutations
    L->>P: Load durable live checkpoints
    L->>K: Seek retained offsets
    L->>P: Deduplicate overlap, commit new events
```

The [real connector integration test](../tests/integration/replay-coordinator.test.ts)
exercises independent observer rejection, committed proof, and delivery after
activation; it requires PostgreSQL/Kafka/Connect. Tested on exact commit
`4ff19e282d00b848045a625373d61085dc7b08cc` (three test cases passed). See
[reliability evidence](reliability-evidence.md) for details and limitations.

## Scope-local durable snapshot + SSE

[`updateProjectionSnapshot`](../packages/projection-runtime/src/feed.ts) takes
the projection transaction client and a callback which mutates/reads the
model. A transaction-scoped advisory lock serializes writers of the same
generation/scope **before** the callback derives its state. The scope revision,
full replacement state and retained change rows are committed together with
the inbox/checkpoint. Use a consistent scope-lock order when one transaction
touches multiple scopes. Scope state is deliberately bounded to 256 KiB.

```mermaid
sequenceDiagram
    participant K as Kafka worker
    participant P as PostgreSQL
    participant H as HTTP/SSE handler
    participant B as Browser
    K->>P: Begin projection transaction; deduplicate; lock scope
    K->>P: Mutate model; publish revision and full snapshot; checkpoint
    K->>P: Commit
    B->>H: GET snapshot (authenticated scope)
    H->>P: Read active generation + state + revision
    H-->>B: State and cursor
    B->>H: GET stream?cursor=...
    H->>P: Read retained changes after cursor in active generation
    H-->>B: SSE id + replacement state
    Note over B,H: Reconnect with Last-Event-ID
    H-->>B: resync event if gap, invalid cursor or switched generation
```

[`PostgresSnapshotFeed`](../packages/projection-runtime/src/feed.ts) reads a
consistent active-state snapshot or a bounded page in one SQL statement. Each
cursor binds the projection, scope, generation and monotonic revision. It is
not an auth credential. The HTTP adapter requires a caller-supplied real
identity/scope authorization check on every request and poll. It limits
connections, page size, retained revisions and socket drain time; it does not
maintain an unbounded client queue. A client closes its EventSource upon
`resync`, fetches the latest snapshot and opens a new stream. This reference
uses full snapshots and periodic polling, not a production high-fanout broker.
The [inventory SSE demo](../examples/inventory/README.md) uses the actual
projection runner with synthetic events and a disposable local database.
The real [executable smoke test](../tests/integration/inventory-feed-demo.test.ts)
validated snapshot, stream and reconnect through the built demo process,
with its exact revision recorded in [reliability evidence](reliability-evidence.md).

## Incremental row collections

The [row collection architecture](row-collections.md) extends the bounded
whole-scope feed with incremental row journals, tombstones, stable snapshot
pages and multiplexed per-binding SSE. It remains a generic public reference,
not a collection of application-specific read schemas.

## Versioned aggregates, typed delivery and source backfill

See the [aggregate lifecycle](aggregate-versioning.md) and [typed dispatch
architecture](typed-dispatch-and-backfill.md) for the explicit-save versioning,
shared projection delivery and fixed source-manifest backfill APIs. The
[capability map](capabilities.md) joins these runtime boundaries into a
standalone source-to-client flow.

## Durable browser replicas

The framework-free [row replica package](row-replica.md) persists staged and
active rows, per-binding cursors and the verified scope/generation identity in
IndexedDB. Grouped delivery resumes from each committed binding cursor. A
server denial purges its binding and fences old handles; logout revokes all
bindings for the principal. The application remains responsible for verified
session/admission and network leadership.
