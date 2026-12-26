# Replay workflow

`REPLAY_ACTION=start` creates the temporary connector, the building generation,
and one partition-verified barrier per replay partition. It prints the barrier
event IDs.

The replay projection consumer must call `ReplayCoordinator.recordBarrier()`
when it processes each barrier. For activation it must provide a module through
`REPLAY_VERIFICATION_MODULE`; that module exports
`createReplayVerification(identity)`, returning the consumer's group ID plus
functions which measure its readable-record lag and calculate the full-fold and
rebuilt-model checksums. Shell-provided lag or checksum strings are rejected.
The command rejects incomplete barriers, lag, failures, or checksum mismatch;
on success it atomically activates the generation and deletes the temporary
connector and logical slot.

`REPLAY_ACTION=recovery-start` is resumable with the same `REPLAY_ID`. It
adopts only the matching failover-safe slot and canonical recovery connector;
an existing unsafe identity aborts rather than being overwritten. Re-running it
after a crash reuses idempotent barriers. `recovery-activate` remains a
separate step after the recovery projection has consumed, deduplicated, and
committed every barrier.

## Optional bounded Kafka replay processing

The existing coordinator's replay topic can be consumed by
[`KafkaProjectionRunner`](../../packages/projection-runtime/src/kafka.ts)
using its opt-in `replayBatch` option. Ordinary live consumers remain
single-record by default. See the
[source-linked architecture and example](../../docs/architecture.md#kafka-replay-worker-mode)
for configuration, retention requirements and batch error behavior.

This worker does not itself mark replay barriers, verify that the historical
fold matches the model, activate a generation, or delete a connector. Record
and reconcile barrier evidence against **committed** inbox/checkpoint state
before considering activation; an independent barrier write is not part of
the model transaction and must not imply that an uncommitted record was
processed. Generation routing and the online catch-up/switch protocol still
require independent validation.
