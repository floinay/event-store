# Replay workflow

`REPLAY_ACTION=start` creates the temporary connector, the building generation,
and one partition-verified barrier per replay partition. It prints the barrier
event IDs.

Use `replayConsumerGroupId(identity)` as the actual replay worker group and opt
in to `KafkaProjectionRunner.replayBatch`. The coordinator derives each barrier
from the committed model inbox and durable checkpoint, checking the canonical
event hash and partition. `recordBarrier` is optional and validates committed
proof, not an independent write. A crash between model commit and observer
notification therefore loses no proof.

For activation supply `REPLAY_VERIFICATION_MODULE`: its exported
`createReplayVerification(identity)` returns that group ID, the runtime's
readable-record lag, and an independent full-fold and model checksum. The
coordinator locks the source events table against appends and the building
generation against replay mutations, checks complete canonical event-ID/hash
reconciliation and committed Kafka barriers, compares the stable fold, then
seeds the live topic checkpoints at the retained low watermark. Start the
live worker with `requireActiveGeneration: true`, the activated generation ID,
and the canonical live topic. Previous events deduplicate through its inbox;
retained-prefix loss fails closed. Configure the previous active worker using
the same active-generation guard before switching. The caller must route
reads using the active generation, stop retired workers and begin the live
worker. Activation is a bounded **write pause**, not zero-downtime. The
coordinator needs source-lock privileges, two independent DB connections for
checksum queries, healthy CDC, and enough Kafka retention to cover handoff.
The CLI tears down the temporary connector after successful activation.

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

The worker does not itself compare the historical fold or activate the
generation. The coordinator now reconstructs proof from committed model state.
Inspect the test evidence before using the cutover in production; a complete
live handoff is not established by the bounded batch test alone.
