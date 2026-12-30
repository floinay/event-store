# Incremental row collections and grouped subscriptions

The full-replacement snapshot feed is useful for small state objects. A larger
collection should not resend its entire dataset after every aggregate event.
The [row journal](../packages/projection-runtime/src/row-journal.ts) is a
separate, reusable API for incremental materialized rows, versioned deletions,
consistent keyset snapshot pages and bounded grouped streaming. It builds on
the same projection inbox/checkpoint transaction, without application-specific
schemas or domain code.

## Write boundary

Use `updateProjectionRows(client, identity, scope, mutate, policy)` from a
`ProjectionTransactionRunner` handler. The callback receives that handler's
transaction client, applies any custom model updates and returns only changed
rows (`{entityId, kind: 'upsert', state}` or `{entityId, kind: 'delete'}`). The
runtime takes a generation share lock and a transaction-scoped binding lock
**before** deriving changes. It serializes concurrent writers of the same scope
and assigns consecutive revisions. Live rows, tombstones in the durable
journal, retention floor, inbox and checkpoint commit or roll back together.
An empty mutation list is valid and initializes revision zero. Replayed inbox
records never rerun the callback. A physical Kafka offset is not a row revision.

```mermaid
sequenceDiagram
    participant K as Projection runner
    participant DB as PostgreSQL
    participant M as Incremental handler
    K->>DB: Begin + deduplicate inbox
    K->>DB: Lock generation and binding
    K->>M: Derive changed rows in transaction
    M-->>K: Upserts and deletions only
    K->>DB: Update row state + append consecutive journal revisions
    K->>DB: Advance retained floor + checkpoint + commit
```

Rows are JSONB with explicit stable entity IDs. The root table uses the
projection identity, generation, scope and entity as its primary key. These
are generic runtime tables, not generated business schemas. Applications are
free to maintain additional indexed read models in the same handler. Keep a
consistent lock order if one transaction touches multiple bindings. Use a
single deployed retention policy per binding.

## Stable snapshots and replay

`PostgresRowCollection.createSnapshot(scope)` allocates a bounded lease and
copies current rows at one revision under the binding lock. The first page
contains explicit authoritative scope/generation metadata, a cursor for that
**same** generation/scope/revision, and a continuation key. `readSnapshotPage(scope, snapshotId, nextAfter, limit)` reads the next
stable keyset page. Live changes arriving between pages do not change their
contents; even an empty snapshot includes a revision-zero cursor.

```mermaid
sequenceDiagram
    participant C as Replica client
    participant API as Collection API
    participant DB as Row tables
    C->>API: Create snapshot for authorized scope
    API->>DB: Bind generation and capture rows at revision R
    API-->>C: Page 1, lease, cursor R
    Note over DB: Concurrent mutations R+1, R+2
    C->>API: Read remaining stable pages
    API-->>C: Same cursor R, final rows
    C->>API: Subscribe from cursor R
    API-->>C: Ordered upserts and tombstones R+1..N
    Note over C: Stage snapshot and apply deltas before activation
```

`readAfter(scope, cursor, limit)` returns contiguous ordered changes, each
with a durable revision and cursor. It returns `resync` for malformed,
wrong-binding, wrong-generation, expired, ahead or gapped cursors. Snapshot
leases pin the needed journal prefix until their deadline or the hard revision
retention bound. Expired leases can be invalidated sooner under high write
volume, forcing a new snapshot rather than guessing missing changes.

The [migration](../migrations/070_projection_row_journal.sql) defines durable
head/floor, row state, change log and leased pages. Writes expire leases and
prune bounded chunks of old revisions. Idle bindings can be maintained by `pruneProjectionRowJournal` within an
operator-owned transaction. Clients may release a completed or abandoned
snapshot lease with `releaseSnapshot` (only after they no longer need its
pinned journal). The scheduler and retention policy remain application-owned. This implementation
limits each row to 64 KiB, 100 mutations per call, pages to 50 rows, and snapshot
leases by configurable row count, total JSON bytes, count and duration. The
copy intentionally has a bounded write pause for that binding. It is not an
unbounded or zero-downtime historical snapshot service.

## Grouped SSE

Mount [`createRowCollectionHandler`](../packages/projection-runtime/src/row-http.ts)
under a collection namespace. It provides:

- `POST /row-snapshots` with `{scope}` creates a lease and first page.
- `GET /row-snapshots?scope=...&id=...&after=...` reads the next keyset page.
- `DELETE /row-snapshots?scope=...&id=...` releases a completed or abandoned
  lease, subject to the same scope authorization.
- `POST /row-stream` with `{subscriptions: [{id, scope, cursor}]}` starts one
  SSE stream for a bounded membership. `id` is the caller's correlation ID,
  not credentials or server identity. Duplicate IDs or scopes are rejected.

Each `changes` SSE frame carries `{subscriptionId, cursor, changes}`; each
change has its own row revision and cursor. `resync` or `denied` affects just
the specified subscription. The linked [browser replica](row-replica.md)
validates explicit snapshot authority, invalidates a single binding on reset
and purges its local rows/handles on authorization denial. A client reconnects by posting its complete
membership with **each binding's last durably applied cursor**, never a global
`Last-Event-ID` that might skip progress in a different scope. The server polls
one bounded page per binding in each round, awaits socket drain or disconnects,
and does not accumulate an unbounded outgoing queue. It checks caller-supplied
scope authorization before creating any snapshot or reading rows and on every
stream poll. Authentication and mapping a principal to an authorized scope
must be supplied by the application; neither cursors nor lease IDs grant access.

```mermaid
flowchart LR
    C[Client per-binding durable cursor map] -->|POST membership| G[Grouped SSE adapter]
    G --> A{Authorize subscription}
    A -->|allowed| R[Read contiguous journal page]
    R --> B{Cursor valid?}
    B -->|yes| S[Scoped changes frame]
    B -->|no| X[Scoped resync frame]
    A -->|revoked| D[Scoped denied frame]
    S --> C
    X --> C
    D --> C
```

Start with the [real PostgreSQL row-journal integration tests](../tests/integration/row-journal.test.ts)
and [Node HTTP contract tests](../tests/unit/row-http.test.ts). The first
exercises transactions and grouped HTTP over actual database changes; the
second isolates authorization, duplicate membership, capacity, per-binding
reset and reconnect behavior. Exact execution evidence belongs in
[reliability evidence](reliability-evidence.md). Production cleanup, storage
index strategy, authentication integration, high-fanout testing, and measured
snapshot pause remain deployment concerns, not guaranteed benchmarks.

## Typed current-row queries

[`PostgresRowQuery`](../packages/projection-runtime/src/row-query.ts) provides a
bounded generic query API over current JSONB rows. Declare a field allowlist
with string, number and boolean types. Predicates, field selection, and sort
keys are inferred from that declaration. The runtime accepts a restricted
set of comparison operators, binds all names and values as SQL parameters,
and orders numeric fields numerically with entity-ID tie-breaking. Missing
or wrongly typed fields do not satisfy a typed predicate and are omitted
from that sorted window. Results can project only the requested fields.

An opaque keyset continuation captures binding, generation, head revision and
query fingerprint. Mutation of that scope invalidates the continuation rather
than silently returning an inconsistent window; a stable leased snapshot
is the API for paging through concurrent mutations. Sort keys and page sizes
are bounded. The caller is responsible for mapping identity to authorized
scope and for declaring indexes appropriate to its real query workload.
This generic JSONB query implementation is not an automatic typed business
table generator, SQL query language or full-text index. It does not expose
an endpoint without an application-supplied authorization layer.

See [the PostgreSQL query and retention test](../tests/integration/row-query.test.ts)
for numeric ordering, stable ties, selection, typed filters, wrong-scope
and mutation-invalidated cursor, lease release and idle maintenance.

## Mutation batch cost

The [row-journal implementation](../packages/projection-runtime/src/row-journal.ts)
retains the prior per-row SQL path by default. The additive policy field
`mutationStrategy: "batched"` explicitly selects one data-modifying CTE for
the row values and journal insert, reducing client round trips. Unique entity
IDs make the upserts/deletes disjoint under the binding lock; ordinal position
determines journal order. In batched mode single-row mutations bypass JSON-array
decoding. Empty mutations preserve the current head without a write, and
retention only updates the floor when it removes a prefix, in either mode.
The public mutation API and transaction semantics remain unchanged.

```ts
await updateProjectionRows(client, identity, scope, deriveMutations); // prior per-row SQL
await updateProjectionRows(client, identity, scope, deriveMutations, {
  mutationStrategy: "batched", // explicitly selected after workload acceptance
});
```

The [matched-rate and isolated CPU results](matched-rate-benchmark.md) found
higher PostgreSQL CPU in some wider-key workloads with batching, despite
fewer SQL calls and better throughput in other profiles. No automatic row-count
threshold is assumed. Use the opt-in only after measuring the intended workload;
the default avoids forcing a batch SQL tradeoff onto existing callers.

```mermaid
flowchart LR
  H[Transaction and binding fence] --> V[Validated distinct row mutations]
  V -->|default| P[Per-row SQL]
  V -->|opt-in batched, single| S[Single-row SQL CTE]
  V -->|opt-in batched, multiple| B[Set-based SQL CTE with ordinality]
  P --> R[Row state and journal]
  S --> R
  B --> R
  R --> C[Durable checkpoint and commit]
```

See [measured same-fixture synthetic throughput and statement counts](benchmarks.md#measured-incremental-row-journal-transactions).

### Default and opt-in strategy validation

The runtime revision `33ab7e5` restores the previous per-row SQL mutation
path as the default and leaves batch SQL explicitly selectable. No public
method signatures, row schema, revision/cursor semantics, lock or transaction
boundaries are removed. Both strategies share validation, generation/scope
fencing, no-op head handling and retention.

Real PostgreSQL validation at `aa374cb` passed **5/5** tests across row
journal and typed row query suites (4.01 s). The parameterized journal test
asserts the actual default path uses six row write statements for three mixed
mutations while opt-in uses one; single upsert/delete use two statements by
default and one in batched mode. Both preserve logical order, JSON-null vs
SQL tombstones, duplicate refusal, transaction rollback and exact checkpoint,
row state and revisions. The representative versioned caller regression and
row query also passed at the same runtime revision during the earlier
combined test invocation; the two journal assertions in that invocation
exceeded the test's snapshot lease quota, corrected by explicitly releasing
the consumed test lease before the final snapshot. This does not change
runtime quota rules. Exact original Docker resource sets remained intact.

These are correctness and path-selection tests, not a repeat of the earlier
matched-rate load benchmark with the final default. The historical measured
batched strategy remains available without forcing the observed CPU tradeoff
on default callers.
