# RFC: Online projection generation rebuild

Status: proposed, not implemented or integration-tested. The existing fenced
rebuild remains the default. This is a standalone Event Store proposal, not a
claim of operational compatibility with another application.

## Goal and first slice

Keep an existing read model active while building a hidden replacement from
committed PostgreSQL history and the canonical Kafka topic. Switch only with
durable source and delivery proof. Do not acquire the existing global
`LOCK TABLE event_store.events IN SHARE MODE` at cutover. A short,
bounded projection-writer pause is acceptable; continuous appends do not imply
continuous projection delivery, consistent cross-projection views, or
uninterrupted SSE sessions.

First scope is one complete namespace, one existing active generation, one
replacement and **dedicated** consumer groups for both. No shared fanout
membership change, partition count change, broker migration, arbitrary replay
ordering or automatic cleanup. A projection with an old shared group cannot
use this first activation path: retiring its target would break its other
members. Design shared-group migration separately.

Current code already provides the constituent primitives:

- [Migration 072](../migrations/072_projection_source_manifest.sql):
  immutable, bounded source manifests; transport epoch bindings; immutable
  shared-group membership.
- [SourceBackfill](../packages/projection-runtime/src/source-backfill.ts):
  page folding, durable manifest ordinal and transactional readiness hook.
- [ProjectionTransactionRunner](../packages/projection-runtime/src/index.ts):
  generation-row status fence, transactional inbox, checkpoint and model
  writes, canonical event ID/hash deduplication.
- [KafkaProjectionRunner](../packages/projection-runtime/src/kafka.ts):
  durable seek, manual acknowledgement, retention checks and read-committed
  gap proof. Its building fence currently comes from replay batch mode.
- [ReplayCoordinator](../tools/replay/src/index.ts) currently requires source
  writer quiescence for source-manifest activation and seeds live checkpoints
  during the source-table fence. Do not weaken this existing path.
- [SharedProjectionFanout](../packages/projection-runtime/src/shared-kafka.ts)
  explicitly rejects building generation processing. Leave that contract intact.

## Source and ordering assumptions

The canonical database is authoritative. The canonical Kafka topic delivers
committed source events (including delayed CDC), using stable stream partition
keys. The topic is delete-only, not compacted, with the existing 24 partitions.
A retained Kafka offset is a per-partition physical position, not an event
number, global sequence, count of visible events or proof of current source
completeness. The source database allocates event numbers before commit.

Manifest order preserves stream revision order but not global commit order.
The new mode therefore requires handlers to produce a deterministic model for
the same source event set despite different valid inter-stream delivery
orders. External effects, clock-dependent folds and cross-stream order
dependencies are excluded. Bootstrap and catch-up must perform identical
business mutations; phase context may affect telemetry but not model content.
The application verifier must independently check semantic model results; a
matching event set or raw journal revision alone is insufficient.

The source manifest precedes the Kafka fold. Applying both concurrently into
one model can violate stream order even when event IDs are deduplicated. The
first implementation must finish the fixed manifest and its transaction-local
hook before consuming its canonical suffix.

## Durable rebuild identity

Proposed migration: an operator-owned rebuild record keyed by projection name
and replacement generation ID, referencing the expected old generation and
existing manifest. Persist immutable:

- Namespace, handler/model version fingerprint and expected active identity.
- Unique dedicated Kafka group ID and topic name, verified cluster and topic
  incarnation IDs, partition topology, source CDC timeline and incident epoch.
  Existing cluster epoch bindings alone do not prove topic incarnation.
- For every partition, the starting retained low watermark captured *before*
  the SQL snapshot. Persist bigint offsets, never JS numbers.
- Lifecycle state, timestamps, bounded proof outcome and final cutover vector.
  A generation with a different proof must be abandoned, not relabelled.

Use an operator lease/fence against concurrent destructive topic maintenance,
CDC recovery and competing activations for the same projection. This is a
new required control-plane capability: a user-supplied label, independently
sampled IDs or an address alone cannot provide it. Source delivery health
and timeline already have explicit durable state, including incident epochs,
in [migration 063](../migrations/063_bind_reconciliation_to_incident_epoch.sql).
Re-read those facts at each transition and under the cutover snapshot.
Design and test the control-plane interlock without taking an append admission
lock for the duration of a rebuild. If the interlock is unavailable or loses
its fence, refuse online activation. Kafka and PostgreSQL do not share an
atomic transaction. External maintenance without the interlock is unsupported.

Use existing operator responsibilities for capture and activation. The current
[worker grants](../migrations/007_grants.sql) permit broad table DML, including
updates to generations and deletion of inbox rows. A restricted dedicated
worker role (or equivalent narrowly scoped capability) is a new prerequisite
for this proof: it must not mark proof accepted, change starts, delete inbox
evidence or set generation status. Audit existing delivery/failure grants
before altering compatibility; do not silently revoke grants from existing
workflows. No new broad permission to read canonical history.

## Protocol

### 1. Capture

Create an untouched building generation. Obtain the verified topology,
retention configuration, identity and low vector from the actual broker under
the maintenance fence. Validate all 24 unique partition entries. Persist the
rebuild identity and starts, then execute the existing bounded source manifest
capture. The capture and stored proof association must commit together or
restart from an untouched generation; do not recapture over consumed state.

Taking the low vector first is deliberate. Every event delivered and removed
before the recorded low must have committed before this later SQL capture.
Anything that commits after the manifest can be read from the retained suffix,
assuming valid CDC delivery and continuous retention. Starting at the current
end after capture has a lost-event window. Starting at the low rather than the
end also avoids relying on Kafka's high watermark as a readable-record cursor.
This argument is conditional on canonical CDC proof; verify source membership
again at cutover.

Existing capture requires no checkpoint or inbox, so do not seed canonical
checkpoints before that capture. Hold no global source lock. Existing manifest
bounds apply; reject oversized captures rather than silently truncate.

### 2. Fold and catch up

Fold manifest pages with the existing namespace dispatcher and building fence.
A failure or restart resumes exactly the same manifest. After durable readiness
and its hook, seed all canonical checkpoints from the persisted starting
vector, once, in a transaction with a building-status check. Require manifest
ordinal completeness. Bind verified cluster/topic incarnation and group to the
generation, require all partition starts, and make seeding idempotent only
when the existing values agree. Never reset advanced checkpoints.

Add a dedicated canonical building mode to KafkaProjectionRunner, separate
from replay batching and active-only mode; require a matching bound identity
and proof for startup and assignment. Use per-record processing by default.
The generation fence is checked in the same transaction as every model,
inbox and checkpoint write. The worker must not infer a missing start from
the broker low watermark. A genuine read-committed physical gap requires
the existing seek/re-observation logic plus verified delete-only topology;
retention moving beyond durable next offset, unknown epoch, or log truncation
means stop, not skip. Retention advancing behind a committed checkpoint is
safe and does not require retaining the whole original prefix.

An ID/hash seen in the manifest is an overlap duplicate: validate the same
hash, advance the canonical checkpoint, do not mutate the model twice.
Any same ID/different hash or canonical-source mismatch refuses activation.
Current inbox stores the first occurrence, not every delivery, so do not
pretend it proves overlap transport positions. Use the transactional durable
checkpoint and broker gap proof for transport; the event ID/hash inbox proves
applied source membership.

Other namespaces and infrastructure events can advance the canonical
checkpoint and inbox, but not this model. Use the namespace handler and
validate skipped envelopes against the source too. A failed non-infrastructure
record must not progress the model or offset. Shared fanout is untouched.

### 3. Verify and activate

Use a distinct coordinator entry point, not the old source-table fence.
Before taking locks, require healthy source delivery, retained next offsets,
verified topology and an independent candidate model verification strategy.
A failed attempt is retryable when ordinary lag clears; invalid identity,
retention loss or corrupt evidence requires a new rebuild.

In one PostgreSQL transaction, with bounded lock/statement timeouts:

1. Lock the rebuild record and both generation rows in a consistent order.
   Re-read status: the expected old generation is still active; replacement is
   building. All old and new handlers in this mode must take generation-row
   share locks, so their transactions are fenced now. Serialize competing
   operators. No lock on the canonical event table.
2. Read both full checkpoint vectors. Require matching persisted source,
   topic incarnation, and transport proof for each. No missing partitions,
   missing checkpoints or pending failures in the covered range. Require
   replacement next offset greater than or equal to old next offset on
   **every** partition. Comparing maximum offsets or lag sums is invalid.
   Revalidate retention and topology with the broker while maintenance
   remains fenced.
3. From one statement-consistent source set materialized *after* the generation
   locks, check the manifest's durable ready marker, dense ordinals, exact count and
   ID/hash match to inbox. Verify each replacement inbox entry belongs to
   canonical source history with the same hash and allowed first-delivery
   origin. Verify every namespace source event visible in this snapshot has
   an identical replacement inbox entry; explicitly reject unknown IDs or
   missing namespace events. This is a deliberately conservative, bounded
   exact reconciliation: it may fail while CDC is catching up and must retry,
   never fall back to a scalar event-number watermark. Events committed after
   this snapshot are handled by the canonical continuation, not silently
   declared part of this fixed proof. Check that old applied namespace IDs
   and hashes are included too. Use READ COMMITTED to acquire the locks, then
   capture the bounded immutable set in one statement (for example an
   operator-only transaction-local temporary relation). A REPEATABLE READ
   snapshot taken before waiting for generation locks may miss already
   committed projection writes; do not use it as the proof snapshot.
4. Verify semantic replacement state against an independent full fold of that
   exact applied namespace set, from that fixed source set and the generation-fenced model
   (or explicitly validated immutable artifacts tied to its event ID/hash
   digest). Use a transaction-scoped verifier accepting the coordinator's
   client and fixed source identity, not an unrelated connection snapshot.
   Include tombstones and materialized rows; exclude physical generation IDs
   and nondeterministic/private metadata. For the first bounded slice, refuse
   a missing verifier, mismatch or timeout. Full-fold verification inside a
   cutover fence may delay projection delivery: optimize only from measured
   evidence, not by weakening proof.
5. Revalidate source incident/timeline state against the immutable proof and
   serialize the final state switch with source epoch transitions. Any such
   short final interlock must be measured for append impact; it cannot span
   capture, fold or reconciliation. Without a working interlock, refuse.
   Persist the accepted vectors, source-set digest, verifier result and
   observed source/broker identity; retire old and activate replacement in
   the same transaction. The existing one-active-generation constraint
   remains authoritative. Keep replacement canonical offsets; **do not**
   seed them again. On ambiguous commit response, query durable state before
   attempting anything further.

A source insert after the fixed source snapshot is safe only under the continued
CDC/epoch/retention contract. It does not conflict with the generation locks.
This protocol does not promise success under sustained source backlog, and
does not assert availability under arbitrary Kafka or CDC failure. A delivery
incident after activation must stop unproven continuation and enter existing
reconciliation procedures, not switch silently back. An operator must never force acceptance merely because a retry times out.

### 4. Continue delivery and readers

Stop the building-only worker on its expected status fence failure, then
start the active-only mode for the replacement using its same dedicated group
and immutable proof. Resume from the durable per-partition next offset, not
the broker group's last acknowledgement. The old generation cannot mutate
after retirement. Guard every alignment and resume against epoch/retention
changes. Keep old rows for the agreed retention period; do not reactivate them
as rollback because their offsets may now be stale. Recovery after activation
requires forward repair or another proven generation.

Existing generation-aware row HTTP/SSE readers must resolve the new active
generation, reject old leases/cursors, and resnapshot the new generation.
Do not concatenate revisions across generations. Verify with a real browser
or actual HTTP/SSE client, not a mocked reset callback.

Expose state, current and starting per-partition vectors, manifest count and
progress, lag/refusal reason, cutover duration and source append latency.
No unbounded retries, new default row strategy, automatic data deletion,
or production rollout.

## Work breakdown

1. Migration 073+ and operator-side persisted proof/capture API, associated
   SQL contract tests. Prove worker privilege denial, immutable topology and
   starts, invalid transitions, concurrent ownership, source-epoch fences.
2. Dedicated building catch-up adapter and typed namespace constructor,
   reusing existing consumer and runner. Explicitly separate delivery
   generation stage from batch strategy. Unit tests of guards, startup and
   resume, then real Kafka+CDC integration for manifest overlap and late
   lower event number. Never change shared group membership.
3. Operator activation coordinator, bounded snapshot audit and
   transaction-scoped verifier; prove both generation locks fence workers and
   that source append remains possible during the lock. Add actual read-model
   and reader resnapshot checks.
4. Run the existing full suite and focused tests with actual
   PostgreSQL/Kafka/CDC. Add a small matched-workload observation of append
   ACK, projection backlog and fence latency; keep per-record default.
   Record raw results, exact revisions, test commands and environment.
   Benchmarks or performance claims are a later independent milestone.

## Required adversarial acceptance tests

Use EventStoreStack with CDC enabled, actual PostgreSQL transactions and
Kafka consumer groups. Start from the existing
[source manifest integration](../tests/integration/source-manifest.test.ts)
and [activation integration](../tests/integration/source-manifest-activation.test.ts).
A new `online-generation-rebuild.test.ts` should independently cover:

- Real active and building consumers with append loop running before,
  during and after capture/fold/cutover. Verify old active model remains
  visible until atomic switch, all final source IDs/hashes and independent
  semantic digest, and final reader rows. Hold cutover generation locks
  while another connection successfully commits source append; fail if DDL or
  source-wide write lock serializes that append.
- Start two source transactions; allocate A's lower event number, commit B,
  capture manifest, then commit A. A is absent from fixed manifest but
  eventually included once through canonical CDC.
- Force manifest/Kafka overlap and consumer retry/rebalance; verify each
  business mutation exactly once, checkpoint progresses, mismatched duplicate
  hash and missing/unknown ID cause refusal.
- Advance old active on one partition while replacement is ahead on another.
  Even if summed lag is zero, cutover refuses; catch up and retry safely.
- Pending source event in pinned reconciliation snapshot refuses until
  replacement catches up. Append after pinned snapshot is delivered after
  activation, not implicitly counted in the proof.
- Retention deletion past a durable next offset, topic recreation with same
  name, cluster/topic/source epoch mismatch, topology change, compacted topic,
  unavailable maintenance fence and malformed/missing vector all refuse
  without resetting an offset. Test an actual deletion and broker metadata,
  not only fabricated configuration. Healthy retention behind checkpoint
  is accepted. Real abort/control record gaps remain handled.
- Inject crash before transaction commit (old remains active) and after
  committed response is lost (replacement remains active), restart dedicated
  worker from DB position, confirm no double application. Also restart after
  manifest capture and after seeding; never regenerate a proof from an
  advanced checkpoint.
- Race two coordinators on the same old generation; at most one switches.
  A blocked old writer cannot proceed after retirement; shared old
  membership is explicitly refused.
- Wrong semantic digest, verifier timeout, failure record or incomplete
  manifest refuses and leaves old generation active. Independent fold
  respects only supported stream ordering; test cross-stream independent
  mutations and deliberate non-deterministic model rejection.
- Open authenticated row subscription and snapshot lease before switch.
  Verify generation-aware resnapshot, no old cursor reuse, reconnect to
  new rows and receive next live updates without cross-generation leakage.

Target commands after implementation:

```sh
npm run build
RUN_INTEGRATION=true npx vitest run --no-file-parallelism tests/integration/online-generation-rebuild.test.ts tests/integration/source-manifest.test.ts tests/integration/source-manifest-activation.test.ts tests/integration/shared-kafka-dispatch.test.ts tests/integration/row-journal.test.ts
npm run test:integration
```

No runtime changes are included in this RFC. Actual execution and independent
review are release gates, not implied by the proposed test matrix.
