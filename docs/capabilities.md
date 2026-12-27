# Standalone runtime capability map

The repository is a buildable workspace of independently reusable packages.
This map identifies the source entry points, integration responsibilities and
verification evidence for the generic primitives. Workspace packages are not
published to a package registry. They contain no application-specific
business modules.

| Capability                                                     | Public API / architecture                                                                                | Boundary                                                                                                                       |
| -------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| Event append, stream read, optimistic concurrency, idempotency | [PostgreSQL store](../packages/postgres-store/src/index.ts), [architecture](architecture.md)             | PostgreSQL is authoritative; transport acknowledgment is not durability.                                                       |
| Typed aggregate fold and upcasting                             | [Aggregate SDK](../packages/aggregate-sdk/src/index.ts), [upcasting](../packages/upcasting/src/index.ts) | Application supplies schemas, domain fold and commands.                                                                        |
| Explicit-save draft, publication and immutable version history | [Versioned aggregate](aggregate-versioning.md)                                                           | One saved draft per stream; no collaborative merge or authorization UI.                                                        |
| Typed event routing, shared Kafka projection workers           | [Typed dispatch and backfill](typed-dispatch-and-backfill.md)                                            | Validated identity dispatch, independent projection transactions, durable minimum checkpoint, explicit transport epoch.        |
| Projection inbox/checkpoints, batch replay, generation fencing | [Architecture](architecture.md), [replay coordinator](../tools/replay/src/index.ts)                      | Source completeness and checksum proof; bounded write pause rather than zero-downtime promise.                                 |
| Direct source backfill                                         | [Typed dispatch and backfill](typed-dispatch-and-backfill.md)                                            | Fixed visible manifest, bounded pages, readiness and explicit source-quiesced activation; no global commit-order cursor claim. |
| Whole-scope snapshots and SSE                                  | [Snapshot architecture](architecture.md#scope-local-durable-snapshot--sse)                               | Small bounded full replacement states, authorization supplied by caller.                                                       |
| Incremental upserts/tombstones and stable paged snapshots      | [Row collections](row-collections.md)                                                                    | Generation-scoped row revisions, retained journal and bounded snapshot leases.                                                 |
| Grouped row subscriptions                                      | [Row collections](row-collections.md#grouped-sse)                                                        | Independent durable cursor per binding, bounded socket drain and membership.                                                   |
| Durable browser replica / per-binding grouped reconnect        | [Row replica](row-replica.md)                                                                            | IndexedDB transactions, staging and generation/principal fences; application owns session admission and network leadership.    |
| Typed current row query and retention maintenance              | [Row query](row-collections.md#typed-current-row-queries)                                                | Generic JSONB field allowlist and revision-fenced keyset; no automatic business schema generation.                             |

## Integration flow

```mermaid
flowchart LR
    C[Application commands] --> A[Aggregate SDK / version lifecycle]
    A --> E[(Authoritative PostgreSQL events)]
    E --> K[CDC and Kafka delivery]
    E --> H[Direct fixed source manifest]
    K --> D[Typed shared dispatch]
    H --> D
    D --> T[Per-projection model + inbox + checkpoint transaction]
    T --> V[(Incremental active generation rows)]
    T --> J[(Durable row journal)]
    V --> Q[Typed current query / stable snapshot]
    J --> G[Grouped resumable SSE]
    Q --> R[Browser durable row replica]
    G --> R
    R --> I[(IndexedDB rows + cursor)]
```

See [reliability evidence](reliability-evidence.md) for exact revisions, test
commands and verified results. Performance, deployment authorization,
retention/cleanup schedules, query indexes, infrastructure failure modes,
package release and production quotas require workload-specific acceptance.

The independent SDK consumer smoke (`npm run test:local-consumer`) uses
temporary private placeholder-version tarballs of the built contracts,
aggregate SDK and browser replica, with all dependencies provided locally.
It demonstrates external import/typecheck feasibility, not formal installable
release metadata for these or the remaining server-side workspace packages.
