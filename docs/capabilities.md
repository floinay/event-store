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

The independent consumer smoke (`npm run test:local-consumer`) packs the
actual seven private, versioned library manifests and installs them outside
the workspace. It verifies compiled declaration/runtime resolution, typed
aggregate and projection dispatch, native Kafka import, the PostgreSQL API
surface, upcasting and a browser-only typed replica. See the
[private distribution preview](distribution.md) for reproducibility,
remaining release boundaries and installation requirements.

## Representative full-stack caller contract

[Versioned caller integration](../tests/integration/versioned-caller-contract.test.ts)
exercises the public aggregate and PostgreSQL append/read APIs together with a
real typed projection runtime, fixed source manifest, fenced generation
activation, shared Kafka delivery and authenticated local HTTP row feed.
The test uses one synthetic document; application-specific permissions and
business semantics remain outside the generic library.

| Caller action                | Public API / checked behavior                                                                                                                                                                              |
| ---------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Load a versioned aggregate   | `createVersionedAggregate`, `load`, `readStream`: immutable published history and current stream revision                                                                                                  |
| Draft/save/publish           | `prepare`, `beginEdit`, `append`: explicit saves, stale stream revision rejected, identical request ID returns the same result                                                                             |
| Define one projection        | `defineEventDescriptor`, `onProjectionEvents`, `createTypedProjectionRuntime`: validated event union and one bootstrap/live dispatcher; the caller owns its transactional domain fold                      |
| Rebuild and activate         | `captureSourceManifest`, `createSourceBackfill`, `activateSourceManifest`: bounded resumable pages, hidden building generation, source/checksum proof and seeded live offsets                              |
| Read and follow publications | `PostgresRowCollection`, `createRowCollectionHandler`: authenticated snapshot, real grouped SSE changes, disconnect/resume from the caller's durable cursor, final snapshot equals reconstructed aggregate |

The previous public append/read, draft and projection APIs remain available;
these caller steps do not require a breaking public API migration. This example
uses the public PostgreSQL store directly, not a generated application-specific
RPC client, code generator, or registry package distribution. It is a
representative composition contract, not exact drop-in compatibility with an
external codebase.

Exact tested revision `afaeba3` (2026-12-27): one real integration test passed
in 75.83 s total on macOS arm64, Node 24.13.1, Docker PostgreSQL 18.4,
Kafka 4.3.1 and CDC fixture. The test accepts the correct save, refuses the
stale concurrent save (`40001`), retries duplicate open and publication with
unchanged result, rebuilds the three historical events, activates only after
checksum proof, streams publication two, disconnects, receives missed
publication three on reconnect, and matches the final snapshot/cursor and
nine-event aggregate stream. The original Docker resource IDs remained intact.

```sh
npm run build
RUN_INTEGRATION=true npx vitest run --no-file-parallelism tests/integration/versioned-caller-contract.test.ts
```

The same exercise also exposed a compile-time issue with passthrough event
envelopes: a string index signature erased the types of known metadata in the
route type. The type-only correction at `fda3bdb` preserves schema-declared
metadata (e.g. `eventId` and `aggregateId` are `string`) along with the literal
identity, narrowed payload and unknown extension fields. The built
[typed consumer example](../examples/inventory/src/typed-routing.ts) enforces
those assignments; strict workspace build and typed dispatch tests (6/6)
passed. The standalone test fixture itself is not included in the workspace
TypeScript project and has existing third-party test-container declaration
diagnostics; no claim is made that every test fixture passes standalone `tsc`.
