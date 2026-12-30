# Durable browser row replica

[`@event-store/row-replica`](../packages/row-replica/package.json) is an independent, browser-safe TypeScript workspace package. It has no dependency on PostgreSQL, Kafka, a frontend framework, or third-party storage libraries. It implements a local row cache with a durable synchronization cursor, using [`IndexedDbReplicaStorage`](../packages/row-replica/src/indexeddb.ts) in browsers. The [`MemoryReplicaStorage`](../packages/row-replica/src/storage.ts) adapter is a deterministic transaction test double and explicit small/session-only fallback; the package never silently falls back to memory.

## Protocol and transactional boundary

The server owns canonical rows and their ordering. The client is a **read replica**, not a second event store or an offline command queue. One binding is scoped by an authenticated principal, an application-chosen binding ID, and a server-authoritative `{ scope, generation }` fence. A string cursor is opaque; a decimal revision is independently checked and must be contiguous for new row changes. The client does not infer generation or authorization from cursor contents.

- A stable snapshot page is `{ snapshotId, scope, generation, cursor, revision, rows, nextAfter? }`. The public row server supplies authoritative scope/generation metadata, validated against the binding; custom trusted transports may omit both if their authority is provided separately. Rows contain `{ entityId, revision, state }`; a continuation token identifies the page's final entity ID. All pages of one snapshot share its ID and base position. An empty snapshot at revision `0` is valid.
- A change is `{ kind: 'upsert', entityId, revision, cursor, state }` or `{ kind: 'delete', entityId, revision, cursor }`. One accepted new revision advances the cursor. A tombstone deletes its row; absence is not sufficient to advance the cursor without the corresponding change.
- Replay of older revisions is ignored after validation, so transport redelivery cannot reapply them. A conflicting cursor at the current revision or a noncontiguous next revision requires resnapshot; there is no unbounded journal of historical cursor hashes in the client. The transport must be authenticated and trusted to map each older revision to its immutable event.
- All writes to rows and the cursor occur in the same IndexedDB transaction. A change batch is planned for continuity **before** it writes a row. Failed writes or row limits abort the entire transaction. A gap sets `needsSnapshot` without applying a valid-looking prefix.

Source: [`RowReplica`, `BindingReplica`, `planChanges`](../packages/row-replica/src/replica.ts) and [`ReplicaStorage`](../packages/row-replica/src/storage.ts).

```mermaid
sequenceDiagram
    participant A as Authenticated application
    participant S as Row snapshot + SSE server
    participant R as BindingReplica
    participant D as IndexedDB
    A->>R: Open principal and authority fence
    R->>D: Transaction: check epoch / binding incarnation
    A->>S: Read stable snapshot pages
    A->>R: beginSnapshot / appendSnapshotPage
    R->>D: Transaction: staged rows + page continuation
    Note over R,D: Active view remains untouched
    A->>S: Replay from snapshot cursor to observed boundary
    A->>R: applySnapshotChanges
    R->>D: Transaction: staged rows + staged cursor
    A->>R: activateSnapshot(expected position)
    R->>D: Transaction: pointer swap + old slot removal
    A->>S: POST group with durable per-binding cursors
    S-->>A: SSE changes / resync by subscriptionId
    A->>R: Apply ordered live changes
    R->>D: Transaction: rows + active cursor
    Note over A,R: Gap -> resnapshot; reconnect from committed cursor
```

## Example

The application must authenticate the principal and resolve the authoritative binding scope/generation first. Example snapshot acquisition is application-owned; use the server's stable snapshot API and authorization, not an arbitrary URL supplied by a client. `activateSnapshot` receives an observed server replay boundary; if no deltas are pending, the snapshot base is itself a consistent boundary.

```ts
import {
  IndexedDbReplicaStorage,
  RowReplica,
  GroupedReplicaConnection,
  consumeGroupedReplicaStream,
} from "@event-store/row-replica";

const storage = await IndexedDbReplicaStorage.open();
const cache = new RowReplica(storage);
const principal = await cache.openPrincipal(verifiedPrincipalId);
const stock = await principal.openBinding("stock-view", {
  scope: firstPage.scope,
  generation: firstPage.generation,
});

// First complete, stable server snapshot. Keep an existing active view intact.
let stage = await stock.beginSnapshot(firstPage);
while (stage.nextAfter !== null) {
  const requestedAfter = stage.nextAfter;
  const page = await readSnapshotPage(stage.snapshotId, requestedAfter);
  stage = await stock.appendSnapshotPage(stage.slot, requestedAfter, page);
}
// Read contiguous deltas from the staged cursor, if needed, until the
// application has reached a verified consistent server boundary.
const caughtUp = await stock.applySnapshotChanges(stage.slot, serverChanges);
if (caughtUp.kind === "resync") throw new Error("Snapshot no longer resumable");
await stock.activateSnapshot(stage.slot, caughtUp.position);

// Reconnect by creating new immutable membership from committed cursors.
const group = await GroupedReplicaConnection.open([
  { id: "stock", replica: stock },
]);
await consumeGroupedReplicaStream("/api/row-feed/group", group, {
  fetch: authenticatedFetch,
  signal: connectionAbortController.signal,
  onResult: (result) => {
    if (result.kind === "resync") requestFreshSnapshot(result.subscriptionId);
    if (result.kind === "denied")
      hideUnauthorizedCollection(result.subscriptionId);
  },
});
```

A local paged read returns `{ rows, token, nextAfter?, needsSnapshot }`. Pass the first page's token to every continuation; if the view changes, `ReplicaStaleReadError` requires restarting the read. The `needsSnapshot` flag distinguishes a retained previously consistent view from a verified current replica; the application decides whether stale reads are acceptable, not the cache.

## Crash/reconnect, fencing, logout

Three IndexedDB stores contain principal-session epochs, binding metadata and rows keyed by principal/binding/slot/entity. Staged rows live in an alternate slot; an interrupted download can resume from its durable `nextAfter` and snapshot ID. Starting a replacement snapshot advances the slot counter and revokes stale stage requests. Snapshot activation checks completion, the expected boundary and non-regression of the active cursor, then swaps the pointer and removes old rows transactionally. Live writes during staging cannot cause activation to move the view backwards.

A generation/scope mismatch cannot write to an existing binding by calling `openBinding` again. The authorized application must explicitly use `rebind(nextFence)` on the current handle, which atomically clears rows, increments the binding incarnation, and invalidates all prior handles. Calling `rebind` with the same fence also clears the binding after authorization denial. On logout, `principal.logout()` increments the persisted principal epoch and deletes that principal's data in one transaction; queued writes or older handles cannot resurrect it. Another authenticated principal's rows remain independent. Opening a new principal epoch is allowed only after checking the actual login state. This is local cache isolation, not an authentication or authorization mechanism and not encrypted storage; any script executing in the application origin may access IndexedDB. Logout must also abort network work and revoke server authentication. If authority cannot be confirmed, the app must hide cache data until reauthorized (or purge it); neither a cursor nor a previous successful request is a credential.

The [`GroupedReplicaConnection`](../packages/row-replica/src/grouped.ts) routes a bounded immutable membership by subscription ID. Its stream helper POSTs `{ subscriptions: [{ id, scope, cursor }] }` and consumes `changes`, `resync` and `denied` SSE events; a complete frame must terminate before application. It validates a frame's cursor against its last change, bounds frame size, drops an incomplete trailing frame, and never sends a global Last-Event-ID. A reset marks that binding only; an explicit denial atomically purges its rows and invalidates prior binding handles (including other tabs), while leaving other bindings intact. a reset from an obsolete cursor cannot invalidate a newer committed view. Reconnect opens a new connection from per-binding durable cursors. Multi-tab **storage writes** are serialized: duplicate deliveries cannot advance twice. One network owner per binding (e.g. Web Locks or application leadership), retries/backoff, refresh credentials, transport timeout/recovery, admission expiry, persistent storage consent and cross-tab UI signaling remain application responsibilities; the library does not initiate a background connection or query the server automatically.

The native IndexedDB adapter requests strict durability, subject to the browser/storage implementation. State per row, page/batch sizes, total rows, snapshot page count and SSE frame bytes are bounded. Native keyset reads use an IndexedDB cursor rather than loading the collection into an in-memory map. The reference memory adapter intentionally clones complete state for rollback, so it is not suitable for large durable collections. This generic cache exposes keyset reads, not application-specific collection filtering, search indexes, schema generation or business/UI requirements.

## Reproduce validation

```sh
npm run build
npx vitest run tests/unit/row-replica.test.ts
# Optional actual browser integration; uses a new isolated temporary profile and localhost only.
RUN_BROWSER_INTEGRATION=true CHROMIUM_PATH=/path/to/chromium \
  npx vitest run tests/integration/row-replica-browser.test.ts
```

The 13 unit cases exercise staged isolation and atomic replacement, resumable partial pages, page rollback, empty snapshots, duplicate delivery, tombstones, gap and conflicting cursor fencing, size/row limits, non-regressing activation, generation/scope CAS, logout/principal isolation across handles, concurrent duplicate update, keyset read consistency, grouped routing and obsolete resets, fragmented UTF-8 SSE and incomplete trailing frames, per-binding reconnect cursor and frame limits.

The [browser integration fixture](../tests/fixtures/browser/row-replica-smoke.mjs) exercises the actual native adapter in a fresh browser profile: database close/reopen, transactional write rollback, duplicate concurrency over two connections, actual localhost grouped HTTP/SSE updates, logout revocation and separate principal preservation. It is optional because CI environments may lack Chromium; unit tests are not a substitute for a native browser run. In an isolated development container where the browser sandbox is unavailable, `CHROMIUM_NO_SANDBOX=true` may be used only for this temporary, local synthetic test profile.

For bounded native request batching, preserved transaction semantics and reproducible baseline/candidate performance measurements, see [browser row replica benchmark](row-replica-benchmark.md).
