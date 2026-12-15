# Properties for the data-streaming SUT, v1

Status: **proposal, for review before any driver code is written.**
Scope: which guarantees the system makes, how each becomes an Antithesis
assertion, where the check lives and what situations the workload must reach.
It does not design the driver itself. That comes after this list is agreed.

**Sources.** Every property is derived from:

- the SUT's code and configuration;
- its README;
- the guarantees that Kafka and DynamoDB document;
- the Antithesis property catalogs for message queues and for reliability in
  general.

Earlier test results are not used to define properties. §8 lists them only as
known bugs, to check the driver against once it runs.

## 0. Principle: the driver checks first

Customers may not accept Antithesis SDK calls in their own source code. So
every property here is checked **from the driver (the test program)**, using
only what an outside client can observe. Checks are placed in tiers, and a
lower tier is used only when the tier above it can't see the condition, or a
run shows it doesn't find the bug:

| Tier | Where the check runs | Code change to the SUT |
|---|---|---|
| **T1 — driver** | The driver's own model, the SUT's HTTP responses, and reads of the SUT's stores: Postgres state-tracker, DynamoDB, and Kafka through the driver's own consumer and admin client | none |
| **T2 — logs** | The driver reads the containers' log lines (Antithesis log-forwarding pattern) | none, but the check depends on the log text |
| **T3 — SDK in the SUT** | `assert_*` calls in the producer or consumer source | yes. Fallback only, kept in a separate change |

Rules that follow from this:

- **Every guarantee has a T1 check, or the doc says why none is possible.**
  T2 and T3 entries are listed as fallbacks, not dependencies.
- **The SDK assertions already in the producer and consumer stay**, but no
  property in this plan relies on them.
- **The driver keeps its own model.** The state-tracker's `produced_*` and
  `consumed_*` columns are written by the SUT, so they are evidence, not ground
  truth. The driver records what it inserted itself: ids, payloads and
  accounts. It uses the state-tracker for what the SUT *claims* happened, and
  checks those claims against its own model and against Kafka and DynamoDB.
- **Coverage instrumentation is a separate question.** The images currently
  link `antithesis_instrumentation` and catalog Kafka's jars. That is a build
  step, not an edit to the source, but it is still a change a customer would
  see (Q5).

## 1. The system under test, as the properties see it

```
state-tracker (Postgres)  ──read unproduced──▶  producer  ──▶  Kafka (3 nodes, KRaft)
   ▲  row per record:                          4 modes          topics bankEO, bankAO
   │  produced_* / consumed_* / seqs                                   │
   └──────────── mark consumed ─────────── consumer (2 modes) ◀────────┘
                                                │ apply as a bank transaction
                                                ▼
                                       DynamoDB-local `accounts` (iban → balance)
```

- **Records.** Each row of `producer` is either a funding record
  (`_banktest_fund_account`: create `iban` with 1000) or a transfer
  (`_banktest_transaction`: move `amount` 0..99 from `from` to `to`).
- **Producer** (`workload/producer/producer/src/main.rs`). On
  `POST /<mode>/<topic>/<n>` it reads up to `n` unproduced rows in id order,
  sends each to Kafka (key = row id), and *then* sets `produced_timestamp`,
  `producer_type` and `produced_seq`.
  - `exactly_once_{single,batch}`: one Kafka transaction per message,
    idempotent and `acks=all`, partition 0, sent to `bankEO`.
  - `atleast_once_{single,batch}`: a plain send that is retried until it
    succeeds, sent to `bankAO`.
  - Each handler holds a service-wide lock for the whole request.
- **Consumer** (`workload/consumer/consumer/src/main.rs`). On
  `POST /<mode>/<topic>/<n>` it reads `n` messages. For each one it commits the
  offset (exactly-once mode, consumer group `2`), marks the row consumed in
  Postgres (`consumed_count += 1`, `consumed_seq` set the first time), and then
  applies it to DynamoDB. The at-least-once mode uses consumer group `1` with
  auto-commit.
  - A fund is a `Put` with the condition `attribute_not_exists(iban)`.
  - A transfer is a `TransactWriteItems` of two `ADD balance` updates.
  - A non-retryable DynamoDB error is logged and the record is dropped.
  - A service-wide lock is held while it reads `n` messages, with no timeout.

### What a client can observe (the T1 surface)

| Surface | What the driver learns |
|---|---|
| Its own model | Every record it inserted: id, payload, topic. Every account it created. |
| Producer and consumer HTTP | Whether each request finished, failed or got no answer, and how long it took |
| State-tracker | What the SUT claims it produced and consumed, the counts, and the event order |
| **Kafka, read by the driver** (new) | An *audit consumer* in its own consumer group reads `bankEO` (`read_committed`) and `bankAO`. That gives what is really in the log: duplicates, order, payloads, phantoms. The SUT's offsets are untouched. |
| **Kafka admin** (new) | The committed offsets of the SUT's groups `1` and `2`, the partition end offsets, and topic configuration |
| DynamoDB | Accounts and balances, read with consistent scans |

The audit consumer and admin client are what make the plan work without
touching the SUT. With them, the driver tells apart *"Kafka holds a duplicate"*
(a producer bug) from *"the consumer applied a record twice"* (a consumer bug),
and sees offsets committed ahead of processing, the window where records get
lost.

### What the system promises, and what it doesn't

| Promised | Not promised |
|---|---|
| Kafka keeps order within a partition, and `bankEO` is written to partition 0 only | Order across `bankEO` and `bankAO`: they are consumed independently, and Kafka orders only within a partition |
| `exactly_once_*` + `read_committed`: each record is delivered and applied once | Exactly-once at the at-least-once modes: duplicates on `bankAO` are allowed |
| `atleast_once_*`: every produced record is eventually consumed, maybe more than once | Bounded latency while faults are active |
| Transfers move money, so they never create or destroy it | No overdraft rule (Q3) |
| The system recovers once faults stop | An order between an account's funding and its transfers. A fund and a transfer can go to different topics, so nothing orders them. The bank promise still holds, so the properties report it when it breaks. |

## 2. Property catalog

**Tier** is where the primary check runs (§0). **When** is *anytime* (checked
repeatedly while faults run) or *quiescent* (checked after faults stop and the
SUT recovers). **Status** says whether the existing workloads already check it
(*existing*), check it but need changes (*changed*), or don't check it (*new*).
**Risk in the code** names the code path that could break the property, as
found by reading it. §3 has the details.

### Safety: delivery

| ID | Property (assertion message) | Tier | Type | When | Status | Risk in the code |
|---|---|---|---|---|---|---|
| S1 | `Instances of exactly_once_producer produces more than once` | T1 Postgres | always | anytime + quiescent | existing | producer commits to Kafka, then marks the row; a crash between re-sends it |
| S1k | `bankEO holds each record at most once` | T1 audit consumer | always | anytime | **new** | same, seen in Kafka |
| S2 | `Exactly-once topic is consumed in the order it was produced` | T1 Postgres | always | anytime + quiescent | existing | low, single partition |
| S2k | `bankEO holds records in the order the producer committed them` | T1 audit consumer | always | anytime | **new** | low |
| S3a | `no exactly-once record is lost` | T1 | always | quiescent | changed (split) | offset committed before processing |
| S3b | `no at-least-once record is lost` | T1 | always | quiescent | changed (split) | auto-commit stores offsets on delivery, not after processing |
| S3 | `Produced data matches consumed data after 30s of not producing and only consuming` | T1 | always | quiescent | existing, kept for history | both of the above |
| S4 | `every record in Kafka was inserted by the driver` (no phantoms) | T1 audit consumer + model | always | anytime | **new** | low |
| S5 | `every record in Kafka carries the payload the driver inserted` (no corruption) | T1 audit consumer + model | always | anytime | **new** | low; guards the gzip and batch paths |
| S6 | `a record is consumed only from the topic its producer mode writes to` | T1 Postgres | always | anytime | **new** | low |

### Safety: business state (DynamoDB)

| ID | Property (assertion message) | Tier | Type | When | Status | Risk in the code |
|---|---|---|---|---|---|---|
| B1 | `Final total equals expected total` | T1 | always | anytime (on 2 equal scans) + quiescent | existing | transfer `ADD` creates unfunded accounts; the later fund `Put` is rejected and dropped |
| B2 | `produced ibans match ibans in dynamo` | T1 | always | anytime + quiescent | existing | same |
| B2m | `every account in DynamoDB was created by the driver` | T1 model | always | anytime | **new** | same, judged against the driver's model |
| B4 | `each account's balance matches the records consumed` | T1 | always | quiescent | **new** | duplicate application; dropped records |
| B3 | `every consumed record is applied to DynamoDB` | T1 via B4 (T2 logs, T3) | always | quiescent | **new** | records marked consumed before they are applied; non-retryable errors dropped |

### Liveness and availability

| ID | Property (assertion message) | Tier | Type | When | Status | Risk in the code |
|---|---|---|---|---|---|---|
| L1 | `the system recovers once faults stop` | T1 | always | quiescent | existing | — |
| L2 | `a produce request completes once faults stop: <mode>` × 4 | T1 | always | quiescent | **new** | both exactly-once modes share one `transactional.id`; retry loops never give up while the lock is held |
| L3 | `a consume request completes once faults stop: <mode>` × 2 | T1 | always | quiescent | **new** | retry loops (table creation, Postgres) never give up while the lock is held |
| L4 | `No unexpected container exits` | Antithesis default | — | whole run | existing | Kafka brokers exit on some startup failures |

Every property above has a T1 check. B3 is the only one where T1 sees just part
of the condition.

## 3. Property details

Each entry gives the condition in checkable form, the T1 check, the code path
that puts it at risk, and the traps that would make it stricter than the
guarantee.

### S1 and S1k — exactly-once records are delivered once

- **S1 (state-tracker).** For every row whose `producer_type` is
  `/exactly_once_*`, `consumed_count <= 1`. This is the existing check.
- **S1k (Kafka).** The audit consumer reads `bankEO` with `read_committed` and
  asserts that no key (row id) appears twice.
- **Risk.** In `handle` (producer `main.rs` ~512–514), `safe_send` commits the
  Kafka transaction and only then does `safe_write_produced` mark the row.
  - If the producer stops between the two, the row is still unproduced, and the
    next request sends it again in a new transaction.
  - Kafka's exactly-once covers only what happens inside Kafka. This step spans
    Kafka and Postgres.
- **Why both checks.** S1k fails at the cause (a duplicate committed in the
  log). S1 fails at the effect, which also includes consumer-side redelivery
  that S1k can't see. Together they say which side broke, without any SUT
  assertion.
- **Trap for S1k.** Read only committed data. An aborted transaction's records
  are in the log but invisible to `read_committed`, which is correct.

### S2 and S2k — `bankEO` is consumed in produce order

- **S2.** Ordering by `consumed_seq` gives non-decreasing `produced_seq`. This
  is the existing check, using the shared Postgres `event_seq` counter rather
  than clocks.
- **S2k.** The audit consumer sees `bankEO` in offset order. Each record's
  `produced_seq` (read from Postgres once the row is marked) must not decrease
  with offset.
- **Trap.** `produced_seq` is assigned *after* the Kafka commit. The two orders
  agree only while producer requests are serialized, which the producer's
  service-wide lock does today. If a run shows the two orders disagreeing,
  check whether that lock still holds before calling it a bug. A row with no
  `produced_seq` yet (the producer crashed after committing) is skipped, not
  flagged.

### S3a and S3b — no acknowledged record is lost

- **Condition.** After faults stop, the system recovers and producing stops,
  every row with `produced_timestamp IS NOT NULL` has
  `consumed_timestamp IS NOT NULL` within a drain window of 30 s. Split by
  producer family so a failure names the promise that broke. Keep the old
  combined S3 message for history.
- **Check.** T1, quiescent.
- **Trap.** The driver must ask the consumer only for records that exist. A
  consume request blocks, holding the consumer's lock with no timeout, until it
  has read `n` messages. Over-asking would hang the drain because of the
  driver, not the SUT.
- **Risk.** Neither consumer mode really delivers at least once:
  - **Exactly-once mode.** `commit_message` runs in `safe_get_consumed`,
    *before* the Postgres mark and the DynamoDB apply. A crash between them
    loses the record.
  - **At-least-once mode.** It uses `enable.auto.commit=true` with librdkafka's
    default `enable.auto.offset.store=true`, so an offset is stored when a
    message is handed over, not after it is processed.
- **T1 exploration that steers toward it.** Use the Kafka admin client. When
  the committed offset of group `1` or `2` is *ahead* of the highest offset
  whose record the state-tracker marks consumed, the loss window is open (§4).
- **Extra cross-check.** The audit consumer distinguishes "lost by Kafka" (the
  record is not in the log) from "lost by the consumer" (it is in the log, but
  the SUT's group committed past it without recording it). Put both in the
  failure details.

### S4 — no phantom messages

- **Condition.** Every record the audit consumer reads has a key that is an id
  the driver inserted, on the topic for that id's producer mode.
- **Check.** T1. The driver's model knows every id it committed. Ids come from
  Postgres `IDENTITY` on the driver's own insert, so the driver learns each one
  with `RETURNING id`.
- **Trap.** Compare against records the driver *inserted*, not ones it saw as
  produced. A record can be in Kafka while its row is still unproduced, because
  the producer marks rows after the Kafka commit. That is not a phantom.

### S5 — no corruption

- **Condition.** The payload of every record in Kafka, the `data` field of the
  serialized row, equals the payload the driver inserted for that id.
- **Check.** T1, through the audit consumer and the driver's model. No SUT
  change is needed, because the driver reads the same bytes the SUT's consumer
  reads.
- **What it doesn't cover.** Corruption *after* the SUT's consumer reads a
  record, between Kafka and DynamoDB. B4 covers that through balances.

### S6 — topic routing

`consumer_type` and `producer_type` are in the same family. This is a T1 SQL
check. A mismatch invalidates S1 to S3.

### B1, B2 and B2m — money and accounts

- **B1** (existing). The sum of balances = 1000 × the number of accounts, on two
  identical consecutive consistent scans. A scan is not isolated from
  `TransactWriteItems`, so a single scan can catch half a transfer.
  - Duplicate transfers and self-transfers move no money, so B1 alone can't see
    them. B4 does.
- **B2** (existing). Every IBAN in DynamoDB comes from a funding record that
  the state-tracker shows as consumed. Read DynamoDB first, then Postgres,
  because the consumer marks a record consumed before it applies it.
- **B2m** (new). The same check against the driver's own account list instead
  of the state-tracker. It catches an account the SUT invents, even if the
  SUT's own bookkeeping agrees with it.
- **Risk.**
  - `safe_transfer` applies `ADD balance` to both accounts. `ADD` creates an
    item that doesn't exist.
  - `safe_fund` is a `Put` conditioned on `attribute_not_exists(iban)`, and
    `is_retryable_error` doesn't list the condition failure, so it is dropped.
  - Funds and transfers can travel on different topics in different modes, so
    nothing makes a fund arrive first. A transfer that arrives first creates
    the account without its 1000, and the fund is then lost for good.

### B4 — balances equal the replayed log

- **Condition.** In the quiescent check, after the drain, each account's
  DynamoDB balance equals a replay that uses the driver's model for the
  payloads and the state-tracker for what was consumed:
  - A fund sets 1000 if the account doesn't exist yet. If it does exist, the
    fund is a no-op, which is the behaviour the code implements.
  - A transfer adds `-amount` and `+amount`, applied `consumed_count` times.
- **Simpler variant** if the replay semantics are disputed: the expected
  balance is `1000 + Σ incoming − Σ outgoing` over consumed transfers, counted
  with multiplicity.
- **Failure details** name the account, the expected and actual balance, and
  the records that touched it. A reader can then see whether the cause was
  double application, a lost fund or a dropped transfer.
- **Trap.** Run it quiescent only, because consumption and application are not
  atomic. Compare as integers.

### B3 — every consumed record is applied

- **T1 (primary).** B4 covers every dropped record that changes a balance: a
  dropped fund, and a dropped transfer between two different accounts.
- **Blind spot.** A self-transfer (`from == to`). The generator and the hegel
  driver both allow one, and I expect DynamoDB to reject a
  `TransactWriteItems` with two operations on one item as non-retryable, so the
  consumer drops it. But a self-transfer moves no money, so its loss is
  invisible to *any* client. By the driver-first rule, this is not a client
  observable violation. It only matters if you consider it bad input that
  should be rejected loudly (Q4).
- **Retry classification.** `is_retryable_error` matches substrings of
  `e.to_string()`. If the AWS SDK's Display text doesn't name the error code,
  throttling would be dropped as non-retryable too. B4 catches that.
- **T2 fallback.** The consumer logs `dynamodb: fatal: non-retryable error` and
  `dynamodb: fatal error encountered`. The driver asserts that neither line
  appears for a record that it considers valid input.
- **T3 fallback, only if T1 and T2 prove blind in a run.** An
  `assert_unreachable` on the drop branches of `safe_fund` and `safe_transfer`.

### L1 — recovery

The existing quiescent assertion: every service answers within 240 s of faults
stopping. If it fails, skip the rest of the quiescent check.

### L2 and L3 — requests complete once faults stop

- **Condition.** With faults stopped and the system recovered, one small request
  to each of the 4 produce modes and the 2 consume modes, for records that
  exist, returns 2xx within a bound, such as 60 s.
- **Why.** L1 only shows an HTTP answer. A service can answer a 404 and still be
  wedged behind its lock.
- **Risk.**
  - Both exactly-once producers set `transactional.id = "eactly_once_id"`.
    Creating the second runs `init_transactions` and fences the first. The
    fenced one's `send` errors are retried forever in `safe_send`, because the
    send loop has no fatal check, all while it holds the `producers` lock.
  - Every `safe_*` helper in both services retries forever with a blocking
    `sleep`. That includes `safe_create_table`, which decides whether the
    table exists by matching the error's display text.
- **Check.** T1. HTTP outcome and latency.

## 4. Exploration assertions: situations the run must reach

These are `sometimes` and `reachable` assertions. A failure means the run never
got there, so the guarantee next to it was never really tested. All of them are
T1.

| Situation | How the driver sees it | Leads to | Status |
|---|---|---|---|
| `a produce request completes: <mode>` × 4 | HTTP | S1 to S3 | existing |
| `a consume request completes: <mode>` × 2 | HTTP | S1 to S3 | existing |
| `a produce/consume request fails or gets no answer` | HTTP | outcomes the driver can't know | existing |
| `a produce request succeeds after a slow or failed attempt` | HTTP latency above the Kafka timeout | retry paths, without SUT logs | **new** |
| `bankAO holds a record more than once` | audit consumer | shows at-least-once duplicates happen, so S1k isn't vacuous by comparison | **new** |
| `an at-least-once record is consumed more than once` | Postgres | the same, at the consumer | **new** |
| `a consumer group's committed offset is ahead of what it recorded` | Kafka admin + Postgres | the loss window for S3a and S3b | **new** |
| `a record is in Kafka while its row is still unproduced` | audit consumer + Postgres | the commit-then-mark window (S1) | **new** |
| `a transfer is consumed before its account's funding` | Postgres `consumed_seq` | B1, B2 and B2m | **new** |
| `an account balance goes negative` (`assert_sometimes_less_than`) | DynamoDB | overdraft handling (Q3) | **new** |
| `the drain starts with records still on both topics` | Postgres | S3a and S3b run with real backlog | **new** |
| `a consumer group rebalances or changes its coordinator` | Kafka admin: group state or generation changes | redelivery paths | **new** |

The rebalance situation would otherwise have needed an SDK call in the
consumer's rebalance callback. Polling the group with the admin client keeps it
T1.

### SDK assertions already in the SUT (not relied on)

They stay as they are, but no property here depends on them. Two problems to fix
if they are ever touched:

- `assert_sometimes!(true, "Consumer failed to commit offset")` in the
  at-least-once branch fires on success, so its name is wrong.
- The `assert_sometimes!(false, X)` halves of the retry pairs add nothing.

## 5. Environment facts the properties depend on (verify before coding)

1. **Topic replication.** `bankEO` and `bankAO` are auto-created. The compose
   file sets no `KAFKA_DEFAULT_REPLICATION_FACTOR`, `KAFKA_NUM_PARTITIONS` or
   `KAFKA_MIN_INSYNC_REPLICAS`, so they are probably RF=1 with 1 partition. With
   RF=1, `acks=all` means one copy, and S3a and S3b depend on that broker
   coming back.
   - The driver can create both topics during setup, RF=3 and
     `min.insync.replicas=2`, through the admin client. That is a deployment
     choice, not a SUT code change (Q6).
   - Check the current setting with `kafka-topics.sh --describe`.
2. **Transaction state log.** Check `transaction.state.log.replication.factor`
   and `min.isr`. The exactly-once modes stall while that log has no ISR quorum.
3. **One partition** is assumed by S2 and S2k. If the partition count changes,
   both become per-partition checks.
4. **The audit consumer's load.** It is one more Kafka client, and it must not
   join SUT groups `1` or `2`. It also should not slow the brokers enough to
   change the bugs found. Poll it on a modest cadence.

### Results (checked 2026-12-15, local `docker compose`, no Antithesis run)

Method: start `antithesis/streaming/config/docker-compose.yaml` locally. The
driver runs only its setup (`wait_ready`, schema, `create_topics`) and then
waits for `/workload-active`, which only Antithesis creates, so no workload
ran. Then inspect the cluster with Kafka's CLI tools in `kafka-1`.

| # | Fact | Result | Verdict |
|---|---|---|---|
| 1 | Topic layout | Driver log: `topics ready: bankEO: 1 partition, RF=3, isr=[2, 3, 1]; bankAO: …same`. `kafka-topics.sh --describe`: both `PartitionCount: 1`, `ReplicationFactor: 3`, `min.insync.replicas=2`, ISR = all 3 | ✅ as Q6 decided |
| 1 | Broker defaults for auto-creation | `auto.create.topics.enable=true`, `default.replication.factor=1`, `num.partitions=1`, `min.insync.replicas=1` | ⚠️ the guess was right: without the driver's setup the topics would be RF=1 |
| 2 | Transaction state log | Created on the first transaction (one test transaction run against a scratch topic, not `bankEO`): 50 partitions, RF=3, `min.insync.replicas=2`, full ISR on all. Broker: `transaction.state.log.replication.factor=3`, `transaction.state.log.min.isr=2`, `unclean.leader.election.enable=false` | ✅ quorum survives one broker down |
| 3 | One partition | Both topics have 1 partition | ✅ S2 and S2k hold as written |
| 4 | Audit consumer stays out of SUT groups | Code: the audit consumers use group ids `antithesis-audit-bankEO` / `-bankAO`, `assign()` instead of `subscribe()`, no commits. The group observer uses group ids `1` and `2` but never subscribes, so it only fetches offsets and never joins. After setup, `kafka-consumer-groups.sh --list` shows no groups | ✅ by code and by the empty group list |
| 4 | Audit consumer load | Each audit rule polls for at most 300 ms / 2000 records | ⏳ can't be measured without a workload; judge it in the first run |

Follow-ups found while checking (not blocking):

- **`ensure_topics` checked only the partition count and RF.** Done: it now
  also reads each topic's `min.insync.replicas` and logs a `WARNING` in the
  `topics ready` line if it isn't 2. Tested locally on a fresh cluster (both
  report 2) and with `bankEO` pre-created at 1 (warning logged).
- **`__consumer_offsets` has `min.insync.replicas=1`** (RF=3). A committed
  offset is acknowledged once the leader has it, which matters to S3a and S3b
  only if a broker loses data it acknowledged. Unclean leader election is off,
  so this isn't a loss path in Antithesis's fault model. Recorded so a loss
  traced to an offset commit isn't a surprise.

## 6. Decisions (were open questions)

Answered on 2026-12-14:

- **Q1. Workload:** extend the hegel driver (`antithesis/streaming/driver`).
- **Q2. Known bugs:** keep them in the SUT as demo material.
- **Q3. Overdraft:** allowed. A negative balance is legitimate, for example
  after a refund, so it gets only the exploration assertion
  (`an account balance goes negative`), never an `always`.
- **Q4. Self-transfers:** not valid input. The driver no longer generates
  them, so the B3 blind spot doesn't arise and no T2 log check is needed.
- **Q5. Coverage instrumentation:** keep the instrumented images.
- **Q6. Topics:** the driver creates `bankEO` and `bankAO` during setup,
  1 partition each, RF=3, `min.insync.replicas=2`, through the admin client.
  The transaction state log keeps Kafka's defaults (RF=3, min.isr=2), which
  three brokers satisfy.

Implementation choices made while writing the driver:

- **Driver-assigned ids.** The driver inserts rows with ids it picks itself
  (`OVERRIDING SYSTEM VALUE`), so it knows every id and payload *before* the
  insert commits. An insert whose outcome is unknown is kept in the model as
  "maybe inserted", which keeps S4, S5, B2m and B4 free of false alarms.
- **B4 uses the simpler variant** (§3): expected balance =
  1000 if the account's funding record was consumed, plus
  `Σ incoming − Σ outgoing` over consumed transfers, counted
  `consumed_count` times. That is the bank's promise, not a replay of the
  code, so a fund lost behind an earlier transfer (finding 2) fails B4.
- **Consume requests are sized from Kafka as well as Postgres.** A consume
  asks for at most `min(unconsumed rows, records the audit consumer has seen
  at or after the group's committed offset)`. That keeps a lost record from
  turning into a blocked consumer that the driver caused.
- **The drain waits for produce requests in flight (D1).** A produce request
  marks its rows produced only after its Kafka commit, so a drain that starts
  while one is still running sees nothing left, and the rows look lost when
  the request finishes. Before draining, the driver waits up to 60 s
  (`REQUEST_BOUND`) for produce requests to finish, and the drain doesn't stop
  while one is in flight. S3a, S3b and S3 judge only rows marked produced
  before the drain ended (`produced_seq` at most the cutoff taken then), so a
  request stuck past the wait (L2's to report) can't turn into a false loss.
- **L3 runs first, before the drain (D2).** Under finding 1 each L2 request
  can take the full 60 s, so an L3 that waited for L2's records often never
  ran. L3 now consumes one record already waiting on each topic as soon as
  the system has recovered, before the drain. The request counts as an
  ordinary consume request, so the drain doesn't ask for its record and the
  replay check waits for it. A mode with nothing waiting is checked after L2,
  on the records L2 produced, as before.
- **The workload leaves one record per topic for L3.** By the final check the
  consumer has usually read everything, so L3 had nothing waiting and fell
  back to L2's records, which finding 1 often stops (at-least-once L3 ran in
  6 of 18 drained timelines in run 41979ec681bfdd8ca4709edb51b64ea5-68-21).
  The workload's consume rule now asks for at most `available − 1`, so the
  newest record on each topic waits for L3, and the drain reads it. L3 still
  falls back to L2 when nothing has been produced to a topic yet. The
  exploration assertion `the drain starts with records still on both topics`
  is now nearly always true, so it says less than before.
- **Rebalance detection** watches each group's state and member list with
  `ListGroups`. The coordinator isn't visible to the client library, so the
  assertion is `a consumer group rebalances`.
- **S2k and S6 and the commit-then-mark gap.** A row sent to `bankEO`, left
  unmarked by a crash and then sent again by an at-least-once request has
  `producer_type` from the second send. S2k only checks records whose
  `producer_type` is exactly-once and that appear once in `bankEO`. S6 does
  report such a row, as a symptom of the same gap.

## 7. Suggested first batch

All T1. Implement, check locally, then one short run:

1. **The audit consumer**, with S1k, S2k, S4 and S5. This is the new
   observation point, and most of the rest builds on it.
2. **S3a and S3b**, plus the exploration assertion that a committed offset is
   ahead of what was recorded.
3. **L2 and L3** (requests complete once faults stop).
4. **B4 and B2m** (balances replay, and accounts against the driver's model).
5. **The new exploration assertions in §4.**

S1, S2, S6, B1, B2 and L1 carry over. After the run, use §8 to judge the driver.
A known bug that T1 misses is a candidate for T2, and only then T3.

## 8. Checking the driver against known bugs

`antithesis/FINDINGS.md` records bugs found by earlier Antithesis runs on this
repo. It is not used to define any property above. Once the driver runs, it
says which properties *should* fail, which is a check on the driver's power to
find bugs:

| Finding | Should be caught by |
|---|---|
| 1. The exactly-once producers fence each other, and the producer hangs | L2 |
| 2. A transfer consumed before its account's funding destroys money | B1, B2, B2m, B4 |
| 3. Consumed ids skip across the two topics (not a bug: no order across topics) | nothing, by design (§1) |
| 4. A consume request for more records than exist blocks the consumer forever | avoided by the driver (S3a and S3b trap) |
| 5. A restarted Kafka broker exits when it can't register (fixed in the compose file) | L4 if it comes back |
| 6. A restarted consumer hangs creating a table that exists | L3, S3a, S3b |
| 7. A producer stop duplicates an exactly-once record | S1, S1k, B4 |
| 8. Kafka 4.3.1 exits on a stop during startup | L4 |

If a property in this table passes for a whole run while the bug is still in
the code, the driver didn't reach it. Look at the §4 exploration assertions to
see which situation the run missed.
