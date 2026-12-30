# Explicit-save versioned aggregate

The public aggregate SDK provides an optional document-style lifecycle. It is
an event-sourced domain helper, not another event store. Its source is
[`packages/aggregate-sdk/src/versioning.ts`](../packages/aggregate-sdk/src/versioning.ts),
exported from `@event-store/aggregate-sdk`.

## State and invariants

One aggregate stream contains the complete lifecycle for one versioned value:

- An optional **saved draft** has a monotonically allocated draft ID, its own
  revision (starting at zero), the published revision it was opened from, and
  immutable, validated JSON content.
- The **published history** is an append-only sequence numbered from one. Each
  publication stores the immutable content and its base version. Older
  publications never change when editing, discarding or publishing a new one.
- The **stream revision** belongs to the Event Store, not the draft or published
  version. Every non-noop lifecycle command appends a single event and advances
  it. The append uses `no_stream` for an empty stream and exact stream revision
  otherwise.

There is at most one saved draft. An unpublished aggregate can open an initial
value; a published aggregate can open any existing publication as a new draft.
A historical base becomes a **new** published version if published, never a
rewrite of the old version. Discard closes a draft and does not remove history.
Each new draft receives a different ID, even if the previous draft was discarded
without saving. Saving, publishing and discarding all require the exact current
`{ id, revision }` token. An old editor cannot affect a newer saved revision or
newly opened draft.

```mermaid
stateDiagram-v2
    [*] --> NoDraft: empty stream
    NoDraft --> SavedDraft: open initial or historical base
    SavedDraft --> LocalEdit: beginEdit (no event)
    LocalEdit --> SavedDraft: save (new saved revision)
    LocalEdit --> SavedDraft: abandon local edit (no event)
    SavedDraft --> SavedDraft: identical save / unchanged publish (no event)
    SavedDraft --> NoDraft: publish saved value (append new history version)
    SavedDraft --> NoDraft: discard (history unchanged)
    note right of NoDraft
        Published history survives all transitions
    end note
```

## Explicit-save and concurrency boundary

`beginEdit` returns a detached mutable copy and a token. Mutating that copy is
local only; abandoning it never writes an event. `save-draft` converts the
edited copy to an immutable validated replacement only if its token matches
the current saved draft. A publication is constructed from the **already
saved** draft; `publish-draft` does not accept content and cannot implicitly
save local edits. `discard-draft` also rejects stale tokens to avoid losing
another editor's changes.

An identical save (canonical JSON equality, independent of object key order)
produces no events. Publishing an identical-to-latest value also produces no
events and leaves the draft open, so a caller can explicitly discard it or
keep editing. No-op plans report the observed stream revision; a no-op is not a
linearizable compare-and-swap against the database. A caller that requires a
fresh result must read the stream again. The event stream may change after
any read.

```mermaid
sequenceDiagram
    participant E as Editor
    participant A as Versioned aggregate SDK
    participant S as Event Store append
    participant P as Durable event stream
    E->>A: load(stream history)
    A-->>E: published version + saved draft token
    E->>A: beginEdit
    A-->>E: detached mutable copy + token
    Note over E: Local changes are not persisted
    E->>A: prepare(save, token, edited value)
    A-->>E: validated event + expected stream revision
    E->>S: append(request ID, event, expected revision)
    S->>P: CAS and atomic append
    alt Revision matches
        P-->>E: committed append
        E->>A: reload stream and reconstruct
        A-->>E: updated saved draft token
    else Competing edit committed
        P-->>E: stale stream revision rejected
        Note over E: Reload and resolve conflict explicitly
    end
    E->>A: prepare(publish, current token)
    A-->>E: publication event referencing saved draft revision
    E->>S: append with CAS
    S->>P: immutable publication event
```

`prepare` returns either `{ kind: "noop", observedRevision }` or a typed append
plan with stream identity, expected revision and event drafts structurally
compatible with the existing
[`PostgresEventStore.append`](../packages/postgres-store/src/index.ts). The caller
supplies the request ID, producer service, authorization and context. On an
ambiguous transport outcome retry **the exact same append plan and request
ID**; do not regenerate a new command against an assumed state. A stale stream
revision is a conflict to resolve explicitly after reading current events,
not a signal to silently overwrite another editor's content.

## Example

```ts
import { createVersionedAggregate } from "@event-store/aggregate-sdk";
import { uuidv7 } from "@event-store/contracts";
import { z } from "zod";

const stream = {
  namespace: "catalog",
  aggregateType: "Document",
  aggregateId: uuidv7(),
};
const schema = z.strictObject({ title: z.string(), count: z.int() });
const aggregate = createVersionedAggregate(stream, (value) =>
  schema.parse(value),
);
let loaded = aggregate.load([]);

// `store` is an existing PostgresEventStore with its authorized context.
async function commit(plan: ReturnType<typeof aggregate.prepare>) {
  if (plan.kind === "noop") return;
  const requestId = uuidv7();
  await store.append({
    ...plan.stream,
    producerService: "catalog-command",
    requestId,
    expectedRevision: plan.expectedRevision,
    events: plan.events,
    context: {
      requestId,
      correlationId: requestId,
      causationId: null,
      actor: { kind: "user", subjectRef: "editor-ref" },
    },
  });
  loaded = aggregate.load(
    await store.readStream(
      stream.namespace,
      stream.aggregateType,
      stream.aggregateId,
    ),
  );
}
await commit(
  aggregate.prepare(
    loaded,
    {
      type: "open-draft",
      source: { kind: "initial", content: { title: "Outline", count: 1 } },
    },
    new Date().toISOString(),
  ),
);
const edit = aggregate.beginEdit(loaded.state);
edit.content.title = "Final";
// UI work above is local only. Save explicitly:
await commit(
  aggregate.prepare(
    loaded,
    {
      type: "save-draft",
      token: edit.token,
      content: edit.content,
    },
    new Date().toISOString(),
  ),
);
// Reload supplied the new saved draft token:
await commit(
  aggregate.prepare(
    loaded,
    {
      type: "publish-draft",
      token: aggregate.beginEdit(loaded.state).token,
    },
    new Date().toISOString(),
  ),
);
// loaded.state.history[0] contains immutable published version 1.
```

## Replay, validation and scope

The reducer accepts four fixed lifecycle event names, schema version 1:
`versioning.draft.opened`, `versioning.draft.saved`,
`versioning.draft.published`, and `versioning.draft.discarded`.
Opened/saved events carry the validated full JSON value. The publication event
references the exact draft ID/revision; reconstructing the ordered history
restores that same content without writing a second mutable copy. Replay checks
stream identity, contiguous stream revision, schema version, recognized event
shape, monotonic draft/publication sequences and permitted transitions. A
malformed or impossible transition fails closed, rather than accepting a
partial history.

The content parser is application-supplied, deterministic and value-preserving:
it validates rather than strips, defaults or transforms persisted payloads.
The SDK rejects non-JSON values and protects against alias mutation by copying
and freezing saved/published content. It inherits the Event Store's direct-PII
field restriction; content must also comply with the application's data policy.
When evolving a domain content schema, use an explicit compatible schema or
an upcasting/migration strategy at the domain boundary. This is not implicit
content migration.

The current reference keeps complete versions in the reconstructed state and
full JSON values in opening/save events. It targets bounded document-like
values; it is not an optimized large-document/delta-storage design. The helper
loads the full stream; no version-retention, compaction, multi-draft collaboration,
merge algorithm, automated republish, UI, durable command queue or separate
projection-storage mechanism is provided. Authorization and conflict UX remain
application responsibilities. Package exports are workspace packages, not a
published npm distribution.

## Reproducible checks

- [`tests/unit/aggregate-versioning.test.ts`](../tests/unit/aggregate-versioning.test.ts)
  exercises save isolation, immutable history, historical re-publication,
  discarded drafts, canonical equality, stale tokens and stream expected
  revisions, replay corruption/identity checks, and JSON validation.
- [`tests/integration/aggregate-versioning.test.ts`](../tests/integration/aggregate-versioning.test.ts)
  uses the real PostgreSQL append/read entry point with a concurrent
  expected-revision conflict, same-request retry, no-op-without-append and
  reconstructed history. It requires a disposable Docker-backed test fixture.

```bash
npm run build
npx vitest run tests/unit/aggregate-versioning.test.ts
RUN_INTEGRATION=true npx vitest run --no-file-parallelism tests/integration/aggregate-versioning.test.ts
```

The integration test verifies the actual persistence boundary, not a second
implementation in a mock store. Test execution results must be recorded with
the tested commit and environment; cloud runs without Docker skip that test.
