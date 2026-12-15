# Findings: plugin-built streaming workload

SUT bugs the new workload surfaces. The failing guarantee properties are the
demo's intended bugs; this file records the evidence for each.

**Latest run (properties-v1 driver, D1 and D2 fixed):**
41979ec681bfdd8ca4709edb51b64ea5-68-21, tenant amber-tiger, commit 2df58da,
12 compute hours, `high_availability` faults. See "Run with D1 and D2 fixed"
at the end: D1's false losses are gone, the log limit no longer trips,
findings 1, 2 and 8 reproduced.

**Run before:** 30cb1b38530d39c068be18328750e3eb-68-21 (commit baa6e2d), see
"Run on the properties-v1 driver": findings 1, 2 and 6 reproduced, new
finding 9, and two driver bugs (D1, D2).

**Previous run:** 8ff1d6f953a5adee728d54ae398cfbea-67-26 (24 compute hours,
[report](https://public.antithesis.com/report/bAgXAqQuOrTfdtBzkrXPdtYx/a3U6991sq_6EoO0SHEXengQGhlACRE5MaQIEOu_yUQ8.html)).
Failing: `Final total equals expected total` and `produced ibans match ibans
in dynamo` (finding 2), `Produced data matches consumed data after 30s ...`
(finding 6), and four consumer `Sometimes` assertions written as
`assert_sometimes!(false, ...)`, which can never pass. Those four are now
`assert_unreachable!`, as in the other session's working copy of
`antithesis-instrumentation`, so they fail only if the consumer really gets a
payload it can't decode. Passing: exactly-once
ordering and no-duplicates, recovery once faults stop, no unexpected
container exits, instrumentation of every component.

## 1. Exactly-once single and batch producers fence each other; the producer hangs forever

- **Seen:** locally, without faults (`antithesis/streaming/runs/local-*`).
- **Cause:** `workload/producer/producer/src/main.rs` gives both exactly-once
  producers the same `transactional.id` (`"eactly_once_id"`). Creating the
  second one calls `init_transactions`, which fences the first. The next
  request to the fenced mode fails `send` with `PurgeQueue` and `safe_send`
  retries it forever (`sleep(1)`, no fatal check on the send path), while the
  handler holds the service-wide `producers` lock. From then on the producer
  serves no request until its container restarts.
- **Log:** `librdkafka: Fatal error: Local: This instance has been fenced by a newer instance`, then `kafka: failed to produce transaction ... PurgeQueue (Local: Purged in queue), retrying...` repeating.

## 2. A transfer consumed before its account's funding destroys money

- **Seen:** locally, without faults, and in run
  517ae013d7b55b3417379a1327527570-67-26: `Final total equals expected total`
  (first at vtime 24.10, 8 accounts, expected 8000, found 1000) and `produced
  ibans match ibans in dynamo` (first at vtime 24.21, 18 IBANs).
- **Run evidence:** fund records 2-80 went to `bankAO`, transfers 81+ to
  `bankEO`. The `bankEO` consumer applied transfers (`dynamodb: transfer
  successful : 85 from ...14 to ...03`) to accounts with no funding yet. When
  `bankAO` was later consumed, each such fund failed (`dynamodb: fatal:
  non-retryable error encountered: service error`) and was dropped, so the
  loss is permanent. Not a check artifact: the balance check needs two
  identical consistent scans, and the IBAN check reads DynamoDB before Postgres.
- **Cause:** the consumer applies a transfer with `ADD balance :amount` on both
  accounts, which creates an account that doesn't exist yet. The account's
  fund record, consumed later, is a `Put` conditioned on
  `attribute_not_exists(iban)`, so it fails with a non-retryable error and is
  dropped. The account exists without its 1000. Fund and transfer records go
  to different topics and modes, so nothing orders them.

## 3. Consumption skips records across the two topics (property replaced)

- **Seen:** locally, and in run 517ae013... at vtime 23.70 (consumed {1, 81},
  ids 2-80 on `bankAO` not yet consumed). All were consumed by vtime ~44:
  nothing is lost.
- **Judgment for the user:** this property (kept unchanged from the old
  harness) asserts that consumed ids are contiguous across both topics, which
  two independently consumed topics never promise. By that reading it is a
  check stricter than the guarantee. A stricter-to-the-design alternative is
  contiguity per topic. The consumer's single service-wide lock makes the lag
  worse: a consume request blocked on one topic (waiting for more records than
  it holds) starves the other topic's consumer.
- **Cause:** the producer reads unproduced records in id order whatever the
  topic, so consecutive ids land on `bankEO` and `bankAO`, whose consumers run
  independently. One topic's consumer lagging leaves gaps in the consumed ids.
- **Resolution:** `antithesis-instrumentation` (e930628) reached the same
  conclusion and replaced the property with `Exactly-once topic is consumed
  in the order it was produced`, using produce/consume sequence numbers. The
  driver now checks that property.

## 4. A consume request for more records than the topic holds blocks the consumer forever

- **Seen:** run 517ae013d7b55b3417379a1327527570-67-26, when the first driver
  version over-asked on purpose (2% of consume calls). At vtime 19.29 it asked
  `bankAO` for 16 records while 2 existed. From 27.61 that request held the
  consumer's service-wide lock in `while count < num_records` with no timeout,
  so every later consume request, including the eventually's drain, queued
  behind it: 6 committed `bankEO` records (ids 3-8) were never read, and
  `Produced data matches consumed data after 30s ...` failed.
- **Cause:** `workload/consumer/consumer/src/main.rs` `handle` loops until it
  has read `num_records` messages, holding `state.consumers` for the whole
  call, and the spawned task keeps running after the HTTP client gives up.
  The old harness asked for 10,000 records in its eventually script, which
  probably explains why that property failed in every old run.
- **Workload:** the driver no longer over-asks, so the drain property now
  tests delivery rather than this hang.

## 5. A restarted Kafka broker gives up and exits when the single controller is unreachable for 60 s

- **Seen:** run 517ae013d7b55b3417379a1327527570-67-26, `No unexpected
  container exits: container: kafka-2, exit code: 1` (vtime 108.69).
- **Timeline:** kafka-2 killed at 42.5 and restarted; for the next 62 s,
  clogs, partitions, two pauses of kafka-2 and a kill of kafka-1 (the only
  controller) kept it from registering. 107.49: `Shutting down because we were
  unable to register with the controller quorum`, then `FATAL Exiting Kafka
  due to fatal exception during startup`.
- **Cause:** Kafka's `initial.broker.registration.timeout.ms` (60 s) with one
  controller voter (`KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093`) and no
  supervisor to restart the broker. Deployment fixes, if wanted: three
  controller voters, a longer registration timeout, or an entrypoint that
  restarts Kafka on exit (not a Compose `restart:` policy).
- **Resolution, partial:** `antithesis-instrumentation` (7f51398) moved to
  three broker+controller nodes; the workload's compose follows it. It still
  happens: run 8a4052b39598dbca43422d6b3ab75dcd-67-26 had kafka-3 (vtime
  231.5) and kafka-1 (257.8) exit 1 the same way. Each restarted while another
  voter was down and partitions or clogs held latency above KRaft's 2 s fetch
  timeout; leaders were elected and resigned within 3-5 s (`Did not receive
  fetch request from the majority of the voters within 3000ms`), so the
  restarted node never registered within 60 s. Raft behaved correctly; Kafka
  exits by design. Options: raise `initial.broker.registration.timeout.ms`,
  or an entrypoint that restarts Kafka on exit.
- **Resolution:** `antithesis-instrumentation` f8a1803 sets
  `KAFKA_INITIAL_BROKER_REGISTRATION_TIMEOUT_MS: 3600000`; with it, run
  8ff1d6f9... had no unexpected container exits.

## 6. A restarted consumer hangs forever creating a DynamoDB table that exists

- **Seen:** run 5493a54273c86fc0a40d7033d4696fca-67-26, `Produced data matches
  consumed data after 30s of not producing and only consuming` (vtime 257.83,
  167 records produced and never consumed). Kafka held all of them
  (`bankAO:0:97`, `bankEO:0:140`) and no consumer group had committed an
  offset: nothing was lost; nothing was consumed.
- **Timeline:** the consumer restarted after faults (`Starting Consumer` at
  219.42). Its first request, at 223.34, called `safe_create_table`, which
  logged `dynamodb: error: failed to create table ServiceError(...
  ResourceInUseException ... "Cannot create preexisting table"), retrying ...`
  every second until the check failed, holding the service-wide lock.
- **Cause:** `workload/consumer/consumer/src/main.rs` `safe_create_table`
  treats "already exists" as success only if `e.to_string()` contains
  `ResourceInUseException`, but an AWS `SdkError`'s Display text never names
  the variant, so it retries forever (with a blocking `std::thread::sleep`
  inside async code). Fix: `e.into_service_error().is_resource_in_use_exception()`.
  Reached once DynamoDB keeps its tables across restarts (e930628).

## 7. Exactly-once delivery breaks end to end: a producer stop duplicates a record

- **Seen:** run 99cf2345eddc3a3e1ffc38b2c5b8d748-67-26, `Instances of
  exactly_once_producer produces more than once` (ids 990 and 235 consumed
  twice).
- **Timeline (id 990):** 139.437 `transaction committed successfully with
  topic bankEO, id 990`, the Postgres UPDATE starts, and at 139.466 a `stop`
  fault hits the producer before it completes. After the restart, 181.629
  `unproduced data query completed successfully: [990, 991, 992]`, and 182.239
  commits id 990 to `bankEO` again. The `read_committed` consumer reads both
  copies (182.42, 182.45) and applies the transfer twice.
- **Cause:** the producer commits the Kafka transaction, then marks the row
  produced in Postgres as a separate step. Kafka transactions give
  exactly-once only inside Kafka. Fixes: mark the row (or a pending state)
  before committing and reconcile on restart, an outbox, or consumer-side
  dedupe by id.

## 8. Kafka 4.3.1 exits on a stop during startup

- **Seen:** run cbc43d11933c4006aa0984d9d38dd402-67-26: kafka-2 and kafka-3
  `exit code: 1`, e.g. `ProcessTerminatingFaultHandler - Encountered fatal
  fault ... NullPointerException: Cannot invoke
  "org.apache.kafka.raft.RaftManager.client()" because "this.raftManager" is
  null`, or the same in `MetadataLoader#installPublishers`, when a `stop`
  lands while the broker is still starting. A Kafka bug, deliberately not
  worked around.

## 9. The consumer drops records when DynamoDB is unreachable

- **Seen:** run 30cb1b38530d39c068be18328750e3eb-68-21, `each account's
  balance matches the records consumed` (B4) at vtime 115.57: 11 funded
  accounts missing from DynamoDB entirely, and others short by the transfers
  that never landed. The state-tracker marks every one of those records
  consumed.
- **Timeline:** `ddb` was killed at vtime 43 and restarted at 63. In between,
  consume requests still returned 200. The consumer logged `dynamodb: fatal:
  non-retryable error encountered: dispatch failure` 20 times and `dynamodb:
  fatal error encountered: dispatch failure` 8 times, and moved on.
- **Cause:** `workload/consumer/consumer/src/main.rs` `is_retryable_error`
  matches substrings of the error text and lists only throttling and server
  errors. A connection failure (`dispatch failure`) isn't on the list, so the
  record is dropped. The consumer has already committed the offset and marked
  the row consumed, so nothing redelivers it. This is the B3 risk ("retry
  classification") in `docs/properties-v1.md` §3, caught by B4 at T1.
- **Fix:** treat dispatch, timeout and I/O errors as retryable (match the
  `SdkError` variant, not the Display text), and apply to DynamoDB before
  committing the offset and marking the row.

## Run on the properties-v1 driver (30cb1b38530d39c068be18328750e3eb-68-21)

12 compute hours on standard, `high_availability`, exclusions
`^(driver|state-tracker)$`. 15 timelines reached the final check (`eventually`),
5 of them ran it to the end.

| Property | Result | Cause |
|---|---|---|
| S1, S1k, S2, S2k, S4, S5, S6, B2m, L1, L4 | pass | — |
| L3 (both modes), L2 `atleast_once_batch` | pass | L3 ran in only 5 timelines (D2) |
| B1 `Final total equals expected total` | **fail** 27 | finding 2: deficits are whole multiples of 1000 |
| B2 `produced ibans match ibans in dynamo` | **fail** 18 | finding 2 |
| B4 `each account's balance matches …` | **fail** 3 | finding 2 (36 accounts short by exactly 1000) and finding 9 |
| L2 produce ×3 modes | **fail** 4–5 each | finding 1: producer logs `fenced`; two requests stuck in flight hold the service-wide lock, so other modes time out too |
| S3a `no exactly-once record is lost` | **fail** 6 | D1 (5 of 6); finding 6 (1 of 6, vtime 314) |
| S3b `no at-least-once record is lost` | **fail** 3 | D1 (all 3) |
| S3 (old combined message) | **fail** 8 | D1 |
| `Logging output was limited` | **fail** | 2.2 GB of output, mostly Kafka INFO logs and the consumer's once-a-second retry lines (Kafka now logs at WARN in this workload) |

All 10 new exploration assertions were reached.

§8 check: findings 1, 2 and 6 were caught. Finding 7 (duplicate after a
producer stop) wasn't: S1 and S1k passed, though the run did reach the
window (`a record is in Kafka while its row is still unproduced`, 41 times).
Findings 5 and 8 didn't occur (L4 passed).

### Driver bugs found by the run

- **D1 (fixed on `fix/properties-v1`). The drain ignores produce requests still in flight.** `eventually()`
  stops new produces, but a request already sent marks its rows produced
  only after the Kafka commit. The drain counts unconsumed rows, sees 0 and
  ends at once. The in-flight request then marks its rows, and `check_lost`
  reports them as lost. Every such failure had both groups' committed offset
  at 0 and the records present in Kafka, 3–11 s into the workload. Fix: wait
  (bounded) for `produce_in_flight == 0` before draining, and count records
  the audit consumer sees past each group's committed offset, not only
  Postgres rows.
- **D2 (fixed on `fix/properties-v1`). L3 runs after the four L2 requests.** Under finding 1 each L2 request
  waits the full 60 s bound, so the timeline often ends before L3 runs. In
  the vtime 314 timeline the consumer was stuck in finding 6 and L3 never got
  to check it. Fix: run the L2 and L3 requests concurrently, or L3 first.

## Run with D1 and D2 fixed (41979ec681bfdd8ca4709edb51b64ea5-68-21)

12 compute hours on standard, `high_availability`, exclusions
`^(driver|state-tracker)$`, commit 2df58da (D1, D2, Kafka at WARN). Launched
without `--test-name`, so it isn't grouped under
`demo-data-streaming-exedev-test`.

| Property | Result | Cause |
|---|---|---|
| S1, S1k, S2, S2k, S4, S5, S6, B2m, L1, L4 | pass | — |
| S3a, S3b, S3 | pass 18 each | D1 fixed: no false losses |
| L3 `exactly_once_pass_through_consumer` | pass 19 | D2 fixed: runs before the drain |
| L3 `atleast_once_pass_through_consumer` | pass 6 | often deferred (nothing waiting on bankAO), then skipped after L2 because L2 hangs (finding 1) |
| `Logging output was limited` | pass | Kafka at WARN |
| B1 `Final total equals expected total` | **fail** 45 | finding 2: every deficit a whole multiple of 1000 (1000 to 22000) |
| B2 `produced ibans match ibans in dynamo` | **fail** 24 | finding 2 |
| B4 `each account's balance matches …` | **fail** 11 | finding 2: every account short by exactly 1000 |
| L2 produce ×4 modes | **fail** 4–21 each | finding 1: e.g. input hash 6323072752809250141, `exactly_once_batch` initialises 0.5 s after `exactly_once_single` and fences it; the L2 record (id 22) is retried every second until the 63 s timeout |
| `container: kafka-1, exit code: 1` | **fail** 1 | finding 8, new trigger (below) |

Instrumentation: all four modules (producer, consumer, driver, Kafka)
instrumented with symbols.

§8 check: findings 1, 2 and 8 caught. Not seen this run: finding 6 (S3a
passed), finding 7 (S1 and S1k passed again, though the window was reached
27 times) and finding 9 (every B4 shortfall is exactly 1000).

**Finding 8, new trigger.** Input hash 6015167280980297128: kafka-1 was
killed at vtime 99.06, restarted at 120.31 under network faults (a `clog`
at 120.81), and at 122.55 logged `Encountered fatal fault: Unhandled fault
in MetadataLoader#installPublishers` (`NullPointerException ... "newPublisher"
is null`), exiting with code 1 at 122.88. The injector's `stop` on kafka-1
is at 122.89, after the crash, so no stop landed during this startup. The
crash can follow a restart alone. With Kafka at WARN, the INFO lines of
that startup aren't in the log.

**Coverage gap left by D2 (fixed on `fix/properties-v1`: the workload's
consume rule leaves one record per topic for L3).** At-least-once L3 needs a record waiting on
bankAO before the drain; when there is none it waits for L2's records, and
under finding 1 L2 often produces none. Exactly-once L3 is covered.
