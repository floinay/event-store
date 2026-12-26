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

The next implementation milestone is to back a similar read model with a
transactional handler, then add a verified historical-generation rebuild and a
durable snapshot + SSE cursor protocol.
