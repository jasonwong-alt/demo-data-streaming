# Hegel workload

A second Antithesis workload for the data-streaming demo, written with the
[Antithesis plugin](https://github.com/antithesishq/antithesis-plugin). It
tests the same system (Kafka, the producer and consumer services,
DynamoDB-local and the Postgres state-tracker) for the same properties as the
test-composer workload in the repository root, but with one
[hegel](https://hegel.dev) driver in place of the data generator, validator
and test-composer scripts. The system's images are the same ones the root
workload builds (same Dockerfiles and tags).

```
streaming/
  config/      docker-compose.yaml: the --config dir (nothing else goes here)
  driver/      the driver (Rust, hegel) and its Dockerfile
```

### What the driver does

One Rust program built on [hegel](https://hegel.dev), the main process of the
fault-free `driver` container. Every random choice comes from hegel, so
Antithesis controls it. Its rules, run concurrently on several workers:

- **insert accounts / insert transfers:** write fund-account and transfer
  records into the state-tracker, as the old data generator client did.
  Transfers pick two different known accounts (no self-transfers),
  favoring the newest, whose funding may not have been consumed yet. Inserts pause while 400 records wait to be produced.
- **produce:** `POST producer:3000/<mode>/<topic>/<n>`, one of the four
  delivery modes (`exactly_once_{single,batch}` to `bankEO`,
  `atleast_once_{single,batch}` to `bankAO`), 1-100 records.
- **consume:** `POST consumer:3000/<mode>/<topic>/<n>`, exactly-once from
  `bankEO` or at-least-once from `bankAO`. A consume call blocks until it has
  read `n` records (holding the consumer's only lock), so it asks only for
  what the state-tracker shows as produced and not yet consumed.
- **checks:** the guarantees below, against the state-tracker and DynamoDB.
- **eventually** (rare): stops faults, waits for every service, stops
  producing, gives the consumer 30 s to drain both topics, runs every check in
  the quiet system, then exits the driver to end the timeline.

Producer and consumer calls run on background threads (at most two
outstanding per service, since each service serves one request at a time), so
a hung service never stalls the driver.

### Properties

The guarantee assertions keep the original harness's messages, so their
history lines up with earlier runs, except the ordering property, which
follows `antithesis-instrumentation` (e930628): the old one flagged id gaps
across both topics, which two independently consumed topics never promise.

| ID | Property | Type | Checked |
|---|---|---|---|
| S1 | Instances of exactly_once_producer produces more than once | always | anytime, and in the eventually |
| S1k | bankEO holds each record at most once | always | audit consumer, anytime and in the eventually |
| S2 | Exactly-once topic is consumed in the order it was produced | always | anytime, and in the eventually |
| S2k | bankEO holds records in the order the producer committed them | always | audit consumer + state-tracker |
| S3a | no exactly-once record is lost | always | eventually |
| S3b | no at-least-once record is lost | always | eventually |
| S3 | Produced data matches consumed data after 30s of not producing and only consuming | always | eventually (kept for history) |
| S4 | every record in Kafka was inserted by the driver | always | audit consumer + driver model |
| S5 | every record in Kafka carries the payload the driver inserted | always | audit consumer + driver model |
| S6 | a record is consumed only from the topic its producer mode writes to | always | state-tracker |
| B1 | Final total equals expected total | always | anytime (on two identical consecutive DynamoDB scans, since a scan isn't isolated from transactions), and in the eventually |
| B2 | produced ibans match ibans in dynamo | always | anytime, and in the eventually |
| B2m | every account in DynamoDB was created by the driver | always | anytime, and in the eventually |
| B4 | each account's balance matches the records consumed | always | eventually |
| L1 | the system recovers once faults stop | always | eventually |
| L2 | a produce request completes once faults stop: `<mode>` (×4) | always | eventually |
| L3 | a consume request completes once faults stop: `<mode>` (×2) | always | eventually, before the drain, on a record the workload leaves on each topic (after L2 if none was produced) |

Every check runs from the driver (see `docs/properties-v1.md`). The driver
has its own Kafka clients: an *audit consumer* that reads both topics from the
start (`bankEO` with `read_committed`) and a group observer that reads the SUT
groups' committed offsets and membership. Neither joins the SUT's groups or
commits. At setup the driver creates both topics with 1 partition, RF=3 and
`min.insync.replicas=2`. It inserts records with ids it picks itself, so its
model knows every id and payload, even for an insert whose outcome is unknown.

Exploration assertions in the driver: `the workload starts`, `a produce
request completes: <mode>` for each mode, `a consume request completes:
<mode>` for each mode, `a produce/consume request fails or gets no
answer`, `a produce request succeeds after a slow or failed attempt`,
`bankAO holds a record more than once`, `an at-least-once record is consumed
more than once`, `a consumer group's committed offset is ahead of what it
recorded`, `a record is in Kafka while its row is still unproduced`, `a
transfer is consumed before its account's funding`, `an account balance goes
negative` (overdrafts are allowed), `the drain starts with records still on
both topics`, `a consumer group rebalances` and `the balance replay check
runs`. The producer and consumer keep their own SDK assertions.

### Faults

`--fault-tolerance high_availability --fault-exclusions '^(driver|state-tracker)$'`.

The original `async_platform` runs injected node kills, stops, pauses and
throttles, partitions, clogs and clock skips on every container except the
state-tracker, which only got CPU throttling (it's the test's bookkeeping).
One difference: the old launcher never put network faults on `kafka-1`, but
did kill, stop and pause it. snouty can't exclude a container from network
faults only, so `kafka-1` now gets network faults too.

### Run it

```bash
cd antithesis/streaming/config
docker compose build
snouty validate .
snouty launch --launcher basic_test --config . --max-compute-hours 24 \
  --fault-tolerance high_availability --fault-exclusions '^(driver|state-tracker)$'
```

Locally, `docker compose up` and then
`docker compose exec driver /opt/antithesis/test/v1/main/first_start_workload`
starts the workload. It can't run alongside the root workload's stack: both
use the same container names and subnet.

### Known findings

See `FINDINGS.md` in this directory.
