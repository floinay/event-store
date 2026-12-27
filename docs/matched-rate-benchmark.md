# Matched-rate live-delivery and fixed-manifest rebuild benchmark

This opt-in synthetic benchmark compares the exact public baseline
`c83ac010aac4b1a4961fb42fa566b3ec5eb6dd75` and candidate
`8519021626651532abb4d1d3f0a97b9704efa670`. Apply the **same benchmark-only**
patch (the test and its fixture counter getter) to each separate checkout;
rebuild each revision's own runtime/dependencies. No private production code,
workload, infrastructure, data or credentials are required. The harness verifies
the named revision's runtime/migration/config diff is empty before startup.

```sh
npm ci
npm run build
BENCHMARK_REVISION=c83ac010aac4b1a4961fb42fa566b3ec5eb6dd75 RUN_MATCHED_RATE_BENCHMARK=true BENCHMARK_OUTPUT=/tmp/matched-rate-result.json \
  npx vitest run --no-file-parallelism tests/performance/matched-rate-live-backfill.test.ts
# In the candidate checkout with the identical test patch:
BENCHMARK_REVISION=8519021626651532abb4d1d3f0a97b9704efa670 RUN_MATCHED_RATE_BENCHMARK=true BENCHMARK_OUTPUT=/tmp/matched-rate-result.json \
  npx vitest run --no-file-parallelism tests/performance/matched-rate-live-backfill.test.ts
```

The test uses the actual gRPC Event Store service, PostgreSQL, Kafka and
Debezium integration fixture. It sends one event per append at a fixed offered
20 events/second, 80 warmup, two steady 120-event measurement windows and one 120-event live + rebuild-attempt window
under unchanged service settings. 64 stable synthetic stream keys preserve
partition mapping between versions. At most 16 requests are in flight; late
scheduler slots and dropped/failed appends are recorded. The run fails on
any measured append error/drop, missing Kafka or durable projection receipt,
or mismatched projection outcomes. No closed-loop backoff alters the offered
slot schedule; offered actual duration, scheduling lateness, successful goodput
and the fixed expected count are reported.

Each event reaches two independent durable members of one shared Kafka group;
each projection writes 20 deterministic row mutations with 128-byte row
payloads, including periodic tombstones. Per-stream rows are disjoint, so
cross-partition interleaving does not affect the final sorted row-state digest.
Before the third window, capture a fixed namespace manifest containing all completed
warmup/earlier events. Concurrently attempt to fold that manifest in 16-record pages as
new live events arrive. The baseline is expected to fail closed on its known
numeric ordinal ordering defect and refuse incomplete activation. The candidate
must complete historical application, commit its transactional ready marker and
refuse stale source activation after live writes. Both must retain the existing
live generation. The candidate is not credited with an online
cutover claim. Manifest capture and post-window refusal/checks are excluded from
measured offered live window; the concurrent rebuild is included.

## Observations and limitations

- Invocation→Kafka first receipt uses a separate real read-committed observer
  group; timestamp is sampled before parsing. The service invocation and
  observer are measured in a common monotonic harness clock. Invocation→ACK
  and invocation→both projections durably visible are separate spans.
- Both-projection visibility uses a transaction-local per-member SQL marker
  after row mutations, queried every 25 ms. The observed time is an upper
  bound on actual commit visibility, including poll/query delay. Raw Kafka
  observer→durable visibility is a signed difference between independent
  consumers, not exact worker receipt→DB commit; negative observations remain
  reported rather than clipped or fabricated.
- At measurement boundaries, resource capture attempts cgroup v2 CPU usage,
  memory current and block-I/O counters for **only** this fixture's PostgreSQL,
  Kafka and Connect containers. If unavailable, values are null. Host `ps`
  snapshots measure Event Store child CPU and boundary RSS where supported;
  Node harness CPU/RSS and PostgreSQL WAL LSN delta are also recorded. CPU,
  WAL and I/O are normalized per 1,000 successfully completed live events only
  in the two comparable steady phases; rebuild-attempt raw counters are retained
  but must not be compared as equivalent work. Memory samples are boundary
  usage, not peak RSS/memory. Container reads are sequential boundary snapshots,
  not synchronized tracing. Docker runtime/background WAL activity and
  instrumentation contribute to these measurements.
- Two comparable steady measurements and one unequal rebuild attempt in each fresh local fixture are **not** a capacity
  test, production SLO, fault-injection suite or certification of the 50 ms
  target. Record raw output, exact revisions and environment; compare offered
  counts, observed delivery and identical model digests before interpreting
  latency/resource ratios. Keep all benchmark profiles/device state matched.

## Measured matched-rate acceptance, 2026-12-27

The same test and fixture patch (test SHA-256
`348d7151171ba9db9c5d791abbf801c0bd3a7fa76aca5f500308b0e36b582179`,
fixture SHA-256 `b40a87cef22b438cd2de8fcb97fbb18834fe844f69e289308f249bb46678219f`)
ran against separately built exact public runtime checkouts, with identical
locked dependencies. On one Apple M3 Max macOS arm64 host, Node 24.13.1/npm
11.8.0, Docker Desktop 29.7.2, PostgreSQL 18.4, Kafka 4.3.1 and the same CDC
fixture, the order was baseline→candidate, then candidate→baseline. Each
fixture was fresh and ran its own warmup. All four opt-in runs passed:
104.82 s, 122.81 s, 98.80 s and 134.33 s respectively (test startup and
cleanup included). Original Docker resource sets were identical after each
fixture automatically stopped (15 containers, 6 active, 29 volumes, 3 networks).

Each revision completed 720 measured events across the two runs, including
480 in matched steady windows and 240 during unequal rebuild attempts. There
were zero append errors, dropped slots, missing observations or duplicate
Kafka receipts in all measured windows. Both live projection row-state
digests matched the corresponding window across revisions. Actual offered
rates remained approximately 20 events/s.

### Steady windows (equivalent work)

| Pair / window | Goodput events/s baseline → candidate | Invocation→Kafka mean / p95 ms baseline → candidate | Invocation→both projections p95 ms baseline → candidate | PG CPU s/1,000 events baseline → candidate |
| ------------- | ------------------------------------: | --------------------------------------------------: | ------------------------------------------------------: | -----------------------------------------: |
| 1 / 1         |                         19.90 → 19.89 |                       14.08 / 20.13 → 17.55 / 26.79 |                                          93.20 → 104.11 |                              16.25 → 15.46 |
| 1 / 2         |                         18.84 → 19.33 |                       20.86 / 39.06 → 20.27 / 30.08 |                                         469.84 → 274.78 |                              14.97 → 23.62 |
| 2 / 1         |                         19.82 → 19.89 |                       18.57 / 27.24 → 22.46 / 39.31 |                                         260.31 → 447.56 |                              13.20 → 21.43 |
| 2 / 2         |                         19.90 → 19.65 |                       16.37 / 23.48 → 18.84 / 28.00 |                                         110.53 → 125.57 |                              10.32 → 23.47 |

The median of the four steady-window means for invocation→both durable
projections was 108.00→107.49 ms; median p95 185.42→200.18 ms (ranges
93.20–469.84 vs 104.11–447.56). Median goodput 19.86→19.77/s. Median
invocation→Kafka mean 17.47→19.56 ms and p95 25.36→29.04 ms, with overlapping
ranges. Thus equal offered work completed, but **no consistent end-to-end
latency improvement** is established by these small windows. The separate
isolated row-journal benchmarks demonstrate the throughput improvement of
that path, not an end-to-end performance guarantee.

| Comparable steady resource, per 1,000 live events | Baseline median (range) | Candidate median (range) |
| ------------------------------------------------- | ----------------------: | -----------------------: |
| PostgreSQL CPU s                                  |     14.09 (10.32–16.25) |      22.45 (15.46–23.62) |
| Kafka CPU s                                       |     16.08 (11.61–22.83) |      14.64 (11.54–26.91) |
| Connect CPU s                                     |     14.47 (11.95–19.60) |      12.92 (11.87–22.36) |
| Event Store service CPU s                         |        1.21 (1.00–1.67) |         1.67 (1.58–1.92) |
| Node benchmark harness CPU s                      |      10.70 (7.95–14.70) |      12.10 (11.66–13.16) |
| Sum of measured CPU s                             |     57.18 (44.63–72.00) |      61.01 (59.82–85.77) |
| PostgreSQL WAL MB                                 |     43.05 (38.62–43.37) |      40.91 (38.67–43.12) |
| PostgreSQL block writes MB                        |     67.62 (63.97–69.77) |      65.60 (63.42–67.79) |
| Kafka block writes MB                             |        0.58 (0.51–0.75) |         0.58 (0.51–0.79) |
| Connect block writes MB                           |        0.51 (0.00–3.82) |         0.51 (0.00–3.89) |

The PostgreSQL CPU result is an important adverse signal: median +59%, three
of four paired windows higher, and both second windows higher. Total measured
CPU median +6.7%, with wide overlapping ranges. This fixture also showed
lower median WAL/block writes and lower median Kafka/Connect CPU. The
benchmark does not isolate which database operation caused the CPU difference
or control every host/activity effect. In particular, batch SQL has fewer
client calls but different server work. **Uniform resource savings are not
established; investigate PostgreSQL CPU on representative matched load before
relying on an operating-cost claim.** No production default or topology change
is justified by this experiment alone.

Maximum **observed boundary** memory for the four comparable windows (range
of per-window endpoint maxima, decimal MB) was PostgreSQL 167.62–192.38 →
166.68–174.28, Kafka 875.06–1,069.68 → 891.24–1,083.97, Connect
606.85–1,149.55 → 597.21–627.99, Event Store service RSS 81.85–125.30 →
125.40–125.45. Service source was unchanged; reverse-order baseline also
observed ~125 MB. These are not peak process RSS, peak cgroup memory, or
attributed production memory savings. The raw counter reported zero block
reads in these steady windows; that is a fixture counter observation, not
proof of zero physical storage reads on any deployment.

### Live rebuild attempt (unequal work, not a resource A/B)

| Pair | Baseline                                                 | Candidate                                             | Live goodput events/s baseline → candidate | Invocation→both projections p95 ms baseline → candidate |
| ---- | -------------------------------------------------------- | ----------------------------------------------------- | -----------------------------------------: | ------------------------------------------------------: |
| 1    | ordinal failure (4.48 ms), incomplete activation refused | 320 records ready (3.081 s), stale activation refused |                              19.82 → 19.90 |                                         602.16 → 173.15 |
| 2    | ordinal failure (5.03 ms), incomplete activation refused | 320 records ready (2.883 s), stale activation refused |                              19.82 → 19.98 |                                         100.40 → 105.47 |

The old active generation remained active and completed all 120 live events
in every attempt. Candidate readiness is not online activation: the fixed
manifest was intentionally stale after additional live writes and activation
was refused. There was no successful cutover or measured cutover pause. The
baseline did not do the same rebuild work, so comparing raw CPU/WAL or
rebuild time as if it completed would be invalid. This demonstrates corrected
rebuild behavior while live traffic continues, not rolling-generation overlap.

Machine-readable results (all synthetic):
[baseline pair 1](benchmark-results/matched-rate-baseline-pair1-20261227.json),
[candidate pair 1](benchmark-results/matched-rate-candidate-pair1-20261227.json),
[baseline pair 2](benchmark-results/matched-rate-baseline-pair2-20261227.json),
[candidate pair 2](benchmark-results/matched-rate-candidate-pair2-20261227.json).
The matched comparison is between these two public revisions only. It does
not establish latency or resource parity with another implementation, peak
memory at saturation, or a production SLO.

### One targeted PostgreSQL CPU attribution pass

Because the matched workload showed an unfavorable PostgreSQL CPU signal,
we isolated the changed row-mutation implementation using the existing real
[transaction-runner benchmark](../tests/performance/row-journal-throughput.test.ts).
The baseline row journal module is built from exact `c83ac010`, the candidate
row journal is the unchanged implementation in `8519021` tested by harness
revision `ffc7610`. Both implementations run through the same current
transaction runner, same PostgreSQL instance and alternating pair order.
This profile uses the same 64-stream, 20-row, 128-byte payload and periodic
tombstone waveform as the matched-rate fixture, with 80 warmups/240 measured
records per variant and two alternating pairs. This is direct transaction
load, not gRPC/Kafka traffic or the 20/s scheduled offer rate. Fixture-only
PostgreSQL cgroup CPU is sampled around each measured section; it includes
incidental DB work, not just one statement. All row/journal hashes matched;
1/1 test passed in 18.22 s, with original Docker sets preserved.

| Pair | Mutations/s baseline → candidate | p95 event ms baseline → candidate | PostgreSQL CPU s/1,000 events baseline → candidate | WAL MB/240 events baseline → candidate |
| ---- | -------------------------------: | --------------------------------: | -------------------------------------------------: | -------------------------------------: |
| 1    |                    1,770 → 1,624 |                     13.48 → 17.14 |                                        6.27 → 8.94 |                          4.550 → 4.557 |
| 2    |                    1,208 → 1,322 |                     20.90 → 20.00 |                                      10.99 → 11.92 |                          4.925 → 4.564 |

This is further evidence of higher PostgreSQL CPU for this changed row path
under the tested wider-key waveform, despite fewer driver calls. The latency
and throughput direction changes between pairs, and the earlier tighter-key
20-row profile showed substantial throughput gains. A universal row-count
threshold or reverting every 20-row batch is therefore not justified by these
results. **The PostgreSQL CPU tradeoff remains unresolved; do not treat this
reference as having passed a uniform speed/resource parity gate.** Further
query-level attribution and target-workload optimization require a separate
bounded investigation. No speculative automatic threshold or production change was made. To avoid
forcing the observed batch CPU tradeoff on existing callers, the final
reference retains its previous per-row SQL default; batch SQL remains
explicit opt-in via [mutationStrategy](row-collections.md#mutation-batch-cost).
The exact earlier `8519021` measured candidate implicitly used batching; the
results above remain historical evidence for that path, not a fresh matched
measurement of the final default. The prior row SQL path is preserved, but
whole-system performance parity for the final default or an external system
is not established.

[Raw attribution evidence](benchmark-results/row-cpu-attribution-20261227.json).
Use the separately built baseline module as in the earlier row-journal
benchmark, with optional fixture-only CPU measurement enabled:

```sh
RUN_ROW_BENCHMARK=true ROW_CPU_ATTRIBUTION=true \
ROW_BENCHMARK_BASELINE_MODULE=/tmp/row-journal-baseline.mjs \
ROW_BENCHMARK_OUTPUT=/tmp/row-cpu-attribution.json \
npx vitest run --no-file-parallelism tests/performance/row-journal-throughput.test.ts
```
