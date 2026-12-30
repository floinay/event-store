# Synthetic inventory reference

Run the deterministic example from the repository root, without Docker:

```bash
npm ci
npm run demo:inventory
npm run test:unit
```

It receives stock in two streams, reserves stock, uses the public upcaster and
projection payload transformer to normalize a legacy event, and projects the
events into an in-memory dashboard. Delivery of the same event ID again leaves
the model unchanged. Feeding the original fixture to a fresh projection gives
the same snapshot.

The example's first item has 10 on hand, 4 reserved and 6 available; the second
has 5 on hand, 2 reserved and 3 available. The event allocation numbers are
deliberately nonmonotonic across streams; stream revision, not that allocation
number, controls the per-item order.

This teaching example uses the repository's aggregate SDK and payload
transformation API but is explicitly **not** a durable projection runner,
historical database scan, Kafka simulator, or SSE implementation. It has no
transactions or persisted inbox/checkpoint; the same process-local Map cannot
survive a crash. The real PostgreSQL projection transaction and Kafka consumer
recovery behavior are exercised by the existing integration suite:

```bash
npm run test:integration
```

## Transactional snapshot and SSE demonstration

The separate `npm run demo:inventory-feed` example is loopback-only and requires
a disposable local PostgreSQL **cluster** containing an already migrated
`event_store` database, cloned to `event_store_feed_demo`. Do **not** run
this on a cluster with an existing application database. The repository
migrations hard-code the database name `event_store`. The command creates a synthetic inventory projection generation in
this dedicated database. The demo uses `ProjectionTransactionRunner` directly
with synthetic consumed records; it does not start Kafka or claim CDC timing.

```bash
# On a freshly initialized disposable local PostgreSQL cluster only,
# create the event_store database as cluster admin, then migrate it.
export DATABASE_URL=postgresql://USER:PASSWORD@127.0.0.1:5432/event_store
MIGRATE_CLUSTER=true npm run migrate
# Clone migrated database from the maintenance DB (no other connections).
psql "$DATABASE_URL" -c "\\connect postgres" -c 'CREATE DATABASE event_store_feed_demo TEMPLATE event_store OWNER event_store_owner;'
export DATABASE_URL=postgresql://USER:PASSWORD@127.0.0.1:5432/event_store_feed_demo
npm run demo:inventory-feed
```

The terminal prints a scoped snapshot `curl` command and a live stream `curl`
command with a random local-demo token. Copy the cursor from the snapshot into
the stream URL in another terminal. Press Enter in the demo terminal to
advance the four inventory events. See the full stock state on each event and
resume via `Last-Event-ID: <last cursor>`. An expired cursor triggers
`event: resync`; fetch a fresh snapshot before reconnecting. The fixed final
inventory quantities match the in-memory example. Stop the demo with Enter;
its data is intentionally retained in the disposable database for inspection.
The HTTP authorization callback uses a local random token solely for this
demo, not a production authentication system.
