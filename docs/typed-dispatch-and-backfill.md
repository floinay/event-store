# Typed projection dispatch and direct source backfill

A projection can subscribe to an explicit event identity and run the same
validated handler during historical bootstrap and live delivery. The library
keeps transport, schema validation, durable projection state and application
read-model logic separate.

## Exact identity routing

[`defineEventRoute`](../packages/projection-runtime/src/dispatch.ts) requires a
namespace, aggregate type, event name, positive schema version and a strict
Zod object. The callback receives that exact identity and parsed payload type.
`TypedProjectionDispatcher.handler("bootstrap" | "live")` yields a
`ProjectionHandler` for the existing transaction runner. Unrelated identities
are skipped inside the transaction (inbox/checkpoint still advance); unknown
versions of owned identities and malformed payloads fail closed. Register each
supported revision explicitly or use an identity-aware upcaster before dispatch.
An identity transformer (`event => event`) preserves the source envelope when
registering historical versions directly.

```ts
const route = defineEventRoute(
  {
    namespace: "inventory",
    aggregateType: "Stock",
    eventName: "inventory.stock.received",
    schemaVersion: 1,
  },
  z.strictObject({ quantity: z.int().positive() }),
  async (client, event, { phase }) => {
    // Only transaction-local writes; projections own their table schemas.
    await client.query("INSERT INTO stock_changes VALUES ($1,$2,$3)", [
      event.eventId,
      event.payload.quantity,
      phase,
    ]);
  },
);
const dispatcher = new TypedProjectionDispatcher([route]);
```

## One Kafka group, multiple durable projection targets

[`createSharedKafkaProjectionRunner`](../packages/projection-runtime/src/shared-kafka.ts)
reuses the existing broker adapter for assignment, retention checks, durable
seek, manual acknowledgement, heartbeats, retries and poison-event handling.
Each member has its own generation, transaction runner, checkpoint store and
handler. Delivery of one record goes through all members sequentially. They
commit independently: if a later target fails, the earlier transaction stays
committed and retry deduplicates it. Kafka acknowledgement advances only
when every member has committed; restart/rebalance aligns at the minimum
member checkpoint. A shared-group failure exhausts bounded retries, records the group failure and publishes a DLQ record; it then pauses the partition and throws without acknowledging the failed offset. A repaired process resumes from the minimum durable checkpoint, not the DLQ position.

```mermaid
sequenceDiagram
    participant K as Kafka
    participant S as Shared consumer
    participant A as Projection A
    participant B as Projection B
    K->>S: Record at offset n
    S->>A: Transaction (model + inbox + checkpoint)
    A-->>S: Committed n+1
    S->>B: Transaction
    B-->>S: Rollback on failure
    Note over S,K: No offset acknowledgement
    S->>A: Retry same record
    A-->>S: Duplicate, already committed
    S->>B: Retry
    B-->>S: Committed n+1
    S->>K: Commit n+1
```

Construct a shared adapter with a stable group ID, a synthetic delivery identity
for group-level failure records, canonical topic, verified cluster epoch, and
fixed member list. A durable membership fingerprint prevents different worker
deployments with the same group ID from subscribing to different projections.
Changing membership or cluster identity requires a new coordinated group;
changing a projection generation requires explicit rebuild/handoff. Each
target's transport epoch must be bound before its checkpoints exist. Unbound
legacy offsets or an epoch mismatch fail closed. Current Kafka bindings require
the caller to supply the **verified** cluster identity from its control plane;
a bootstrap address or user-entered label is not proof of cluster identity.

The existing [`ReplayCoordinator`](../tools/replay/src/index.ts) optionally
accepts `liveClusterEpoch` in its verification module when seeding live
checkpoints during the existing fenced replay activation. Supply the same
verified value to the shared adapter. Otherwise those checkpoints cannot be
adopted into this epoch-aware adapter without a new verified rebuild. A target
without a previously seeded durable checkpoint requires the complete retained
log. Do not use a new empty member on a truncated topic.

Shared fanout is live-only, not a replay batch API. Group identity and member
configuration must remain immutable during deployment. Multiple replicas can
run the same config; multiple differently configured groups should not mutate
the same projection generation concurrently. This does not assert
cross-projection atomic visibility; each member commits independently.

## Direct committed-source backfill

The public event store allocates `event_number` before transaction commit.
Therefore a query such as `event_number > lastNumber` over an actively written
namespace may lose an older-number transaction that commits late. The original
[`source manifest migration`](../migrations/072_projection_source_manifest.sql)
uses a separate bound: a privileged capture materializes one transactionally
visible namespace's committed envelopes and hashes in a fixed ordered set.
Dense ordinals are assigned by deterministic event-number **allocation order**
within that fixed set. This preserves per-stream order, but is not global commit
order across independently written streams. A later-committed event is not in
that manifest, regardless of its allocated number. A newly captured manifest
sees it.

```mermaid
flowchart TD
    A[Committed source rows visible to one SQL statement] --> B[Immutable namespace manifest]
    B --> C[Bounded ordinal page]
    C --> D[Projection transaction runner: verify hash, apply, durable inbox and checkpoint]
    D --> E{Checkpoint equals manifest count?}
    E -->|No| C
    E -->|Yes| F[Transactional afterBootstrap hook]
    F --> G[Mark fixed source ready]
    H[Late source commit with lower allocated number] -. excluded from fixed manifest .-> B
    H --> I[New capture or separate verified live catch-up]
```

1. Create an untouched `building` generation.
2. A privileged operator calls `captureSourceManifest(operatorPool, identity,
namespace, maxEvents)`. Capture is idempotent per generation and namespace;
   the event count is bounded (default 100,000, maximum 1,000,000). The worker
   receives access to fixed manifest contents, rather than direct canonical
   event table reads. Capture copies canonical envelope JSON, so plan the
   database storage, statement timeout and retention/cleanup explicitly. No
   automatic deletion of retained manifests is implemented.
3. Use `SourceBackfill` with a `ProjectionTransactionRunner` for the same
   generation, `dispatcher.namespaceHandler(namespace, "bootstrap")`, and optional
   `afterBootstrap` (transaction-local DB writes only). Call `runPage()` until
   `ready` is true; repeat after a restart, preserving the same identity and
   manifest. Each page atomically applies its inbox/model/checkpoint using the
   normal batch primitive. The manifest's ready marker commits only after its
   complete checkpoint and successful after-bootstrap hook. Concurrent
   completion attempts serialize on the manifest row; rollback permits retry.
4. The ready marker proves **fixed historical set completeness**, not active
   live readiness. The generation remains building until a separate verified
   activation. To switch a single-namespace model, the operator explicitly
   quiesces source writers before capture and calls
   `ReplayCoordinator.activateSourceManifest(identity, verification)` with the
   namespace, verified live cluster epoch and independent full-fold checksum.
   The coordinator reuses the replay activation's source-table/generation
   fence, requires the durable ready marker and exact ordinal checkpoint,
   reconciles every current namespace source ID and hash to the fixed manifest
   and committed inbox, checks failure state and checksums, then captures the
   canonical Kafka topic's retained low watermarks and epoch under the same
   fence before retiring/activating. A source event committed after capture
   causes refusal, even if its event number is older. Rebuild a fresh
   generation under source quiescence; a stale fixed manifest cannot be
   silently extended. This is a bounded write-pause workflow, not an online
   catch-up protocol or zero-downtime guarantee. The live dispatcher must use
   `namespaceHandler(namespace)` with only the proven namespace; unrelated
   namespace traffic is checkpointed but never applied. The existing
   replay-to-live proof remains a separate path for replay-topic rebuilds.

Handlers must confine effects to the transaction and respect source order;
external effects or business-specific cross-stream order guarantees are out
of scope. Capture is deliberately materialized and bounded, not a continuous
CDC tail or unbounded SQL scan with a commit-order promise.

## Validation

- [Typed identity and payload cases](../tests/unit/typed-dispatch.test.ts).
- [Shared fanout partial commit/retry and retention cases](../tests/unit/shared-projection-fanout.test.ts).
- [Real PostgreSQL committed-set, failed page/hook, resume and readiness cases](../tests/integration/source-manifest.test.ts).
- [Actual Kafka shared consumer, independent targets and cluster/membership fencing](../tests/integration/shared-kafka-dispatch.test.ts).
- [Existing fenced replay handoff with epoch seed](../tests/integration/replay-coordinator.test.ts).

The real integration tests require Docker PostgreSQL/Kafka/CDC. Run with
`RUN_INTEGRATION=true npx vitest run --no-file-parallelism tests/integration/source-manifest.test.ts tests/integration/shared-kafka-dispatch.test.ts tests/integration/replay-coordinator.test.ts`
after building. The [direct activation integration](../tests/integration/source-manifest-activation.test.ts) separately checks incomplete/stale manifest refusal, canonical hash/checksum mismatch, activated epoch and offsets, and actual post-switch live events. Test code is not evidence of execution; record exact executed
revision/environment/results separately.
