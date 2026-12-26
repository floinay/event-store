# Architecture and guarantees

This is a reference implementation, not a guarantee that every workload or
deployment is production-ready. The diagrams distinguish the current repository
from the proposed live read-model API.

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

## Proposed next architecture: rebuilding and live views

The current public projection runtime already includes inboxes, checkpoints,
schema upcasting and generation records. It does not provide a complete generic
historical-rebuild plus snapshot/SSE/browser demo. The following design is a
target rather than an implemented feature.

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
  than assuming an allocated event number is a commit-order cursor.
- Make replay deterministic; use bounded transactional batches. A failed batch
  must not expose partial read-model state or advance its checkpoint.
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
- Historical replay and live API: proposed; test before making guarantee claims.
- Measurements: [benchmark methodology](benchmarks.md).
