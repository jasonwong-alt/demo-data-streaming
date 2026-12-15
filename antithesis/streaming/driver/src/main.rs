//! Antithesis driver for the data-streaming demo.
//!
//! The system under test is a bank pipeline. Records land in the
//! state-tracker (Postgres), the producer service moves them to Kafka under
//! one of four delivery modes, and the consumer service reads them back and
//! applies them to account balances in DynamoDB.
//!
//! The Antithesis fuzzer provides randomness to the Hegel driver to generate
//! the records, the calls that push them through the pipeline, and check the
//! results.

use antithesis_instrumentation as _;

mod kafka;

use antithesis_sdk::prelude::*;
use hegel::TestCase;
use hegel::generators as gs;
use hegel::stateful::machine;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

const INITIAL_FUNDING: i64 = 1000;
/// The producer and the consumer each handle one request at a time so two
/// requests in progress are enough to keep them busy.
const MAX_IN_FLIGHT: usize = 2;
/// Duration of time a rule waits for its request. After that the request
/// keeps running in the background so the test can move on.
const WAIT_FOR_OUTCOME: Duration = Duration::from_secs(1);
/// Duration of time a background request may take before the driver gives up
/// on it.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(300);
/// Duration of time a rule pauses when it has nothing to do. This happens
/// when a service is busy or enough records are already waiting.
const IDLE: Duration = Duration::from_millis(200);
/// Stop inserting records while this many are still waiting to be produced.
const MAX_BACKLOG: i64 = 400;
const MAX_ACCOUNTS: usize = 300;
/// Duration of time the consumer gets to finish reading once producing has
/// stopped.
const DRAIN_WINDOW: Duration = Duration::from_secs(30);
const RECOVERY_DEADLINE: Duration = Duration::from_secs(240);
/// Once faults stop and the system recovers, a small produce or consume request
/// must finish within this bound (L2, L3).
const REQUEST_BOUND: Duration = Duration::from_secs(60);
/// The producer's Kafka send timeout. A produce request slower than this went
/// through at least one retry.
const KAFKA_SEND_TIMEOUT: Duration = Duration::from_secs(60);
/// librdkafka's default auto-commit interval, used by the at-least-once
/// consumer group.
const AUTO_COMMIT_INTERVAL: Duration = Duration::from_secs(5);
const FUND: &str = "_banktest_fund_account";
const TRANSFER: &str = "_banktest_transaction";

#[derive(Clone, Copy, Debug)]
struct ProduceMode {
    route: &'static str,
    topic: &'static str,
    idx: usize,
}

const PRODUCE_MODES: [ProduceMode; 4] = [
    ProduceMode {
        route: "exactly_once_single",
        topic: "bankEO",
        idx: 0,
    },
    ProduceMode {
        route: "exactly_once_batch",
        topic: "bankEO",
        idx: 1,
    },
    ProduceMode {
        route: "atleast_once_single",
        topic: "bankAO",
        idx: 2,
    },
    ProduceMode {
        route: "atleast_once_batch",
        topic: "bankAO",
        idx: 3,
    },
];

#[derive(Clone, Copy, Debug)]
struct ConsumeMode {
    route: &'static str,
    topic: &'static str,
    /// The `producer_type` values of the records that land on this topic.
    producer_types: [&'static str; 2],
    idx: usize,
}

const CONSUME_MODES: [ConsumeMode; 2] = [
    ConsumeMode {
        route: "exactly_once_pass_through_consumer",
        topic: "bankEO",
        producer_types: ["/exactly_once_single", "/exactly_once_batch"],
        idx: 0,
    },
    ConsumeMode {
        route: "atleast_once_pass_through_consumer",
        topic: "bankAO",
        producer_types: ["/atleast_once_single", "/atleast_once_batch"],
        idx: 1,
    },
];

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

struct Config {
    producer_url: String,
    consumer_url: String,
    ddb_url: String,
    pg: String,
    kafka: Vec<String>,
}

impl Config {
    fn from_env() -> Self {
        Config {
            producer_url: env_or("PRODUCER_URL", "http://producer:3000"),
            consumer_url: env_or("CONSUMER_URL", "http://consumer:3000"),
            ddb_url: env_or("DDB_URL", "http://ddb:8000"),
            pg: env_or(
                "PG_CONN",
                "host=state-tracker user=u password=p dbname=d connect_timeout=3",
            ),
            kafka: env_or("KAFKA_BROKERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092")
                .split(',')
                .map(str::to_string)
                .collect(),
        }
    }
}

// ---------------------------------------------------------------------------
// Clients
// ---------------------------------------------------------------------------

/// A pool of Postgres connections to the state-tracker.
struct Pg {
    conn: String,
    pool: Mutex<Vec<postgres::Client>>,
}

impl Pg {
    fn with<T>(
        &self,
        f: impl FnOnce(&mut postgres::Client) -> Result<T, postgres::Error>,
    ) -> Result<T, String> {
        let pooled = self.pool.lock().unwrap_or_else(|e| e.into_inner()).pop();
        let mut client = match pooled {
            Some(c) => c,
            None => {
                let mut c = postgres::Client::connect(&self.conn, postgres::NoTls)
                    .map_err(|e| format!("connect: {e}"))?;
                c.batch_execute("SET statement_timeout = 10000")
                    .map_err(|e| format!("set statement_timeout: {e}"))?;
                c
            }
        };
        match f(&mut client) {
            Ok(v) => {
                self.pool
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(client);
                Ok(v)
            }
            // The call failed so close this connection instead of reusing it.
            Err(e) => Err(e.to_string()),
        }
    }
}

fn agent(timeout: Duration) -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(2))
        .timeout(timeout)
        .build()
}

#[derive(Debug, Clone)]
enum Outcome {
    /// The service answered 2xx so the request finished.
    Ok,
    /// The service answered with an error status.
    Failed(String),
    /// The service did not answer so the request may have run or may still be
    /// running.
    Unknown(String),
}

fn post(agent: &ureq::Agent, url: &str) -> Outcome {
    match agent
        .post(url)
        .set("Content-Type", "application/json")
        .call()
    {
        Ok(_) => Outcome::Ok,
        Err(ureq::Error::Status(code, resp)) => {
            Outcome::Failed(format!("{code} {}", resp.into_string().unwrap_or_default()))
        }
        Err(e) => Outcome::Unknown(e.to_string()),
    }
}

/// Calls DynamoDB's JSON API. The local DynamoDB checks that a request is
/// signed but does not check the signature so a placeholder is enough.
fn ddb_call(agent: &ureq::Agent, url: &str, target: &str, body: &Value) -> Result<Value, String> {
    let resp = agent
        .post(url)
        .set("Content-Type", "application/x-amz-json-1.0")
        .set("X-Amz-Target", &format!("DynamoDB_20120810.{target}"))
        .set(
            "Authorization",
            "AWS4-HMAC-SHA256 Credential=dummy/20250101/us-east-1/dynamodb/aws4_request, \
             SignedHeaders=content-type;host;x-amz-target, Signature=0",
        )
        .send_string(&body.to_string());
    match resp {
        Ok(r) => r
            .into_string()
            .map_err(|e| e.to_string())
            .and_then(|s| serde_json::from_str(&s).map_err(|e| e.to_string())),
        Err(ureq::Error::Status(code, r)) => {
            Err(format!("{code} {}", r.into_string().unwrap_or_default()))
        }
        Err(e) => Err(e.to_string()),
    }
}

/// Returns every account in DynamoDB's `accounts` table with its balance.
/// Returns `None` when the table doesn't exist yet because the consumer has
/// not read anything.
fn ddb_scan(agent: &ureq::Agent, url: &str) -> Result<Option<BTreeMap<String, f64>>, String> {
    let mut accounts = BTreeMap::new();
    let mut start: Option<Value> = None;
    loop {
        let mut body = json!({"TableName": "accounts", "ConsistentRead": true});
        if let Some(k) = &start {
            body["ExclusiveStartKey"] = k.clone();
        }
        let page = match ddb_call(agent, url, "Scan", &body) {
            Ok(p) => p,
            Err(e) if e.contains("ResourceNotFoundException") => return Ok(None),
            Err(e) => return Err(e),
        };
        for item in page["Items"].as_array().cloned().unwrap_or_default() {
            let iban = item["iban"]["S"].as_str().unwrap_or_default().to_string();
            let balance = item["balance"]["N"]
                .as_str()
                .and_then(|n| n.parse::<f64>().ok())
                .unwrap_or(f64::NAN);
            accounts.insert(iban, balance);
        }
        match page.get("LastEvaluatedKey") {
            Some(k) if !k.is_null() => start = Some(k.clone()),
            _ => return Ok(Some(accounts)),
        }
    }
}

fn tcp_up(addr: &str) -> Result<(), String> {
    let sock = addr
        .to_socket_addrs()
        .map_err(|e| format!("resolve {addr}: {e}"))?
        .next()
        .ok_or(format!("resolve {addr}: no address"))?;
    TcpStream::connect_timeout(&sock, Duration::from_secs(2))
        .map(|_| ())
        .map_err(|e| format!("{addr}: {e}"))
}

// ---------------------------------------------------------------------------
// The driver's state
// ---------------------------------------------------------------------------

/// A record as the driver inserted it. This is the driver's ground truth: the
/// state-tracker's produced/consumed columns are the SUT's claims about it.
struct Inserted {
    /// The `data` column exactly as inserted.
    data: String,
    /// The record type, stored in the `topic` column: FUND or TRANSFER.
    kind: &'static str,
    /// False while the insert's outcome is unknown: the row may or may not
    /// exist.
    certain: bool,
}

/// A transfer or a funding record, parsed back from `Inserted::data`.
enum Op {
    Fund {
        iban: String,
    },
    Transfer {
        from: String,
        to: String,
        amount: i64,
    },
}

impl Inserted {
    fn op(&self) -> Option<Op> {
        let v: Value = serde_json::from_str(&self.data).ok()?;
        let s = |k: &str| v.get(k).and_then(Value::as_str).map(str::to_string);
        if self.kind == FUND {
            Some(Op::Fund { iban: s("iban")? })
        } else {
            Some(Op::Transfer {
                from: s("from")?,
                to: s("to")?,
                amount: v.get("amount")?.as_i64()?,
            })
        }
    }
}

struct Shared {
    cfg: Config,
    pg: Pg,
    /// Makes HTTP calls with a short timeout for checks and readiness.
    quick: ureq::Agent,
    /// Makes producer and consumer calls with a long timeout.
    slow: ureq::Agent,
    /// Lists the IBANs of the accounts the driver has created.
    accounts: Mutex<Vec<String>>,
    next_account: AtomicI64,
    /// Every record the driver inserted, or may have inserted, by row id. The
    /// driver picks the ids itself so it knows them before the insert commits.
    model: Mutex<BTreeMap<i32, Inserted>>,
    next_id: AtomicI32,
    /// The driver's own reader of both topics.
    audit: Mutex<kafka::Audit>,
    /// Reads the SUT consumer groups' committed offsets and membership.
    groups: Mutex<kafka::Groups>,
    /// Whether the last request of each produce mode failed or got no answer.
    produce_failed_last: [AtomicBool; 4],
    /// Set once the run has shown a transfer consumed before its account's
    /// funding. That query is costly and the assertion needs only one example.
    seen_transfer_before_fund: AtomicBool,
    produce_in_flight: AtomicUsize,
    consume_in_flight: AtomicUsize,
    /// Counts the records per topic that in-progress consume calls have
    /// already asked for so two calls don't ask for the same records.
    consume_requested: [AtomicI64; 2],
    /// Tells rules to stop inserting, producing, and consuming during the
    /// final check.
    quiescing: AtomicBool,
    eventually: Mutex<()>,
    /// Holds the lock while a consume call counts the available records and
    /// claims some so two calls can't claim the same records.
    consume_reserve: Mutex<()>,
    eventually_calls: AtomicI64,
    started: Instant,
}

static SHARED: OnceLock<Arc<Shared>> = OnceLock::new();

fn log(msg: impl AsRef<str>) {
    println!("driver: {}", msg.as_ref());
}

/// Prints a waiting message only when it changes to keep the log short.
struct WaitLog(String);
impl WaitLog {
    fn say(&mut self, msg: String) {
        if msg != self.0 {
            log(&msg);
            self.0 = msg;
        }
    }
}

impl Shared {
    // ---- readiness ---------------------------------------------------------

    /// Returns the services that are not ready yet. Returns an empty list when
    /// all of them are ready.
    fn not_ready(&self) -> Vec<String> {
        let mut down = vec![];
        if let Err(e) = self.pg.with(|c| c.simple_query("SELECT 1").map(|_| ())) {
            down.push(format!("state-tracker: {e}"));
        }
        if let Err(e) = ddb_call(&self.quick, &self.cfg.ddb_url, "ListTables", &json!({})) {
            down.push(format!("ddb: {e}"));
        }
        // The producer and consumer have no health endpoint so the driver treats
        // any HTTP answer, even a 404, as ready.
        for (name, url) in [
            ("producer", &self.cfg.producer_url),
            ("consumer", &self.cfg.consumer_url),
        ] {
            match self.quick.get(url).call() {
                Ok(_) | Err(ureq::Error::Status(..)) => {}
                Err(e) => down.push(format!("{name}: {e}")),
            }
        }
        for b in &self.cfg.kafka {
            if let Err(e) = tcp_up(b) {
                down.push(format!("kafka {e}"));
            }
        }
        down
    }

    fn wait_ready(&self, deadline: Option<Instant>) -> Vec<String> {
        let mut wl = WaitLog(String::new());
        loop {
            let down = self.not_ready();
            if down.is_empty() {
                log("every service answers");
                return down;
            }
            wl.say(format!("waiting for: {}", down.join("; ")));
            if deadline.is_some_and(|d| Instant::now() > d) {
                return down;
            }
            std::thread::sleep(Duration::from_millis(500));
        }
    }

    fn create_schema(&self) {
        let mut wl = WaitLog(String::new());
        loop {
            let r = self.pg.with(|c| {
                c.batch_execute(
                    "CREATE TABLE IF NOT EXISTS producer (
                        id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        data TEXT,
                        topic VARCHAR(255) DEFAULT NULL,
                        produced_timestamp TIMESTAMP DEFAULT NULL,
                        producer_type VARCHAR(255) DEFAULT NULL,
                        consumed_timestamp TIMESTAMP DEFAULT NULL,
                        consumer_type VARCHAR(255) DEFAULT NULL,
                        consumed_count INT DEFAULT 0,
                        produced_seq BIGINT DEFAULT NULL,
                        consumed_seq BIGINT DEFAULT NULL
                    );
                    -- The producer and consumer give each produce and consume
                    -- event the next number from this one counter so order
                    -- checks don't depend on each container's clock.
                    CREATE SEQUENCE IF NOT EXISTS event_seq;",
                )
            });
            match r {
                Ok(()) => {
                    log("state-tracker schema ready");
                    return;
                }
                Err(e) => wl.say(format!("creating the producer table: {e}")),
            }
            std::thread::sleep(Duration::from_millis(500));
        }
    }

    // ---- state-tracker queries ---------------------------------------------

    fn backlog(&self) -> Result<i64, String> {
        self.pg.with(|c| {
            c.query_one(
                "SELECT count(*) FROM producer WHERE produced_timestamp IS NULL",
                &[],
            )
            .map(|r| r.get::<_, i64>(0))
        })
    }

    /// Counts the records on this topic that the consumer has not read yet.
    fn unconsumed(&self, mode: &ConsumeMode) -> Result<i64, String> {
        let types: Vec<&str> = mode.producer_types.to_vec();
        self.pg.with(|c| {
            c.query_one(
                "SELECT count(*) FROM producer
                 WHERE producer_type = ANY($1) AND consumed_timestamp IS NULL",
                &[&types],
            )
            .map(|r| r.get::<_, i64>(0))
        })
    }

    /// Inserts the records in one transaction, with ids the driver picks. The
    /// records enter the model before the insert, as uncertain, and become
    /// certain once it commits. A failed insert may still have committed, so
    /// its records stay in the model as uncertain.
    fn insert(&self, rows: &[(Value, &'static str)]) -> Result<(), String> {
        let rows: Vec<(i32, String, &'static str)> = rows
            .iter()
            .map(|(d, k)| {
                (
                    self.next_id.fetch_add(1, Ordering::SeqCst),
                    d.to_string(),
                    *k,
                )
            })
            .collect();
        {
            let mut model = self.model.lock().unwrap_or_else(|e| e.into_inner());
            for (id, data, kind) in &rows {
                model.insert(
                    *id,
                    Inserted {
                        data: data.clone(),
                        kind,
                        certain: false,
                    },
                );
            }
        }
        let r = self.pg.with(|c| {
            let mut tx = c.transaction()?;
            for (id, data, kind) in &rows {
                tx.execute(
                    "INSERT INTO producer (id, data, topic) OVERRIDING SYSTEM VALUE
                     VALUES ($1, $2, $3)",
                    &[id, data, kind],
                )?;
            }
            tx.commit()
        });
        if r.is_ok() {
            let mut model = self.model.lock().unwrap_or_else(|e| e.into_inner());
            for (id, ..) in &rows {
                if let Some(m) = model.get_mut(id) {
                    m.certain = true;
                }
            }
        }
        r
    }

    /// Creates both topics before anything can auto-create them (Q6).
    fn create_topics(&self) {
        let mut wl = WaitLog(String::new());
        loop {
            match kafka::ensure_topics(&self.cfg.kafka.join(",")) {
                Ok(desc) => return log(format!("topics ready: {desc}")),
                Err(e) => wl.say(format!("creating topics: {e}")),
            }
            std::thread::sleep(Duration::from_secs(1));
        }
    }

    /// The number of records the SUT's consumer group can still read on this
    /// topic, as far as the driver can tell: the records the audit consumer has
    /// seen at or after the group's committed offset.
    fn kafka_available(&self, mode: &ConsumeMode) -> Result<i64, String> {
        let committed = self
            .groups
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .committed(mode.idx)?;
        Ok(self
            .audit
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .count_from(mode.idx, committed))
    }

    /// How many records a new consume request on this topic may ask for. A
    /// consume request blocks, holding the consumer's only lock, until it has
    /// read that many, so asking for a record that isn't there would hang the
    /// consumer because of the driver. The state-tracker's unconsumed rows
    /// overcount when a record is lost, and Kafka overcounts while the
    /// at-least-once group's commit lags its position, so take the smaller.
    /// Call it with `consume_reserve` held.
    fn available(&self, mode: &ConsumeMode) -> Result<i64, String> {
        let pg = self.unconsumed(mode)?;
        let kafka = self.kafka_available(mode)?;
        Ok(pg.min(kafka) - self.consume_requested[mode.idx].load(Ordering::SeqCst))
    }

    // ---- background requests -----------------------------------------------

    /// Sends the request on a background thread and waits up to `wait` for
    /// the result. Runs `done` when the result arrives even if that is later.
    fn send(
        self: &Arc<Self>,
        url: String,
        wait: Duration,
        done: impl FnOnce(&Shared, &Outcome) + Send + 'static,
    ) -> Option<Outcome> {
        let (tx, rx) = mpsc::channel();
        let me = self.clone();
        std::thread::spawn(move || {
            let outcome = post(&me.slow, &url);
            done(&me, &outcome);
            let _ = tx.send(outcome);
        });
        rx.recv_timeout(wait).ok()
    }

    fn produce(self: &Arc<Self>, mode: ProduceMode, n: i64) -> Option<Outcome> {
        if self.produce_in_flight.fetch_add(1, Ordering::SeqCst) >= MAX_IN_FLIGHT {
            self.produce_in_flight.fetch_sub(1, Ordering::SeqCst);
            std::thread::sleep(IDLE);
            return None;
        }
        let url = format!(
            "{}/{}/{}/{}",
            self.cfg.producer_url, mode.route, mode.topic, n
        );
        log(format!(
            "produce: sending {} {} {n}",
            mode.route, mode.topic
        ));
        let start = Instant::now();
        self.send(url, WAIT_FOR_OUTCOME, move |s, outcome| {
            s.produce_in_flight.fetch_sub(1, Ordering::SeqCst);
            log(format!("produce: {} {} {n}: {outcome:?}", mode.route, mode.topic));
            let ok = matches!(outcome, Outcome::Ok);
            let secs = start.elapsed().as_secs_f64();
            let details = json!({"mode": mode.route, "records": n, "outcome": format!("{outcome:?}"), "secs": secs});
            let failed_before = s.produce_failed_last[mode.idx].swap(!ok, Ordering::SeqCst);
            assert_sometimes!(
                ok && (failed_before || start.elapsed() > KAFKA_SEND_TIMEOUT),
                "a produce request succeeds after a slow or failed attempt",
                &json!({"mode": mode.route, "records": n, "secs": secs, "previous_failed": failed_before})
            );
            match mode.route {
                "exactly_once_single" => assert_sometimes!(ok, "a produce request completes: exactly_once_single", &details),
                "exactly_once_batch" => assert_sometimes!(ok, "a produce request completes: exactly_once_batch", &details),
                "atleast_once_single" => assert_sometimes!(ok, "a produce request completes: atleast_once_single", &details),
                _ => assert_sometimes!(ok, "a produce request completes: atleast_once_batch", &details),
            }
            assert_sometimes!(!ok, "a produce request fails or gets no answer", &details);
        })
    }

    fn consume(self: &Arc<Self>, mode: ConsumeMode, n: i64) -> Option<Outcome> {
        if self.consume_in_flight.fetch_add(1, Ordering::SeqCst) >= MAX_IN_FLIGHT {
            self.consume_in_flight.fetch_sub(1, Ordering::SeqCst);
            std::thread::sleep(IDLE);
            return None;
        }
        self.send_consume(mode, n, WAIT_FOR_OUTCOME)
    }

    /// Sends a consume request already counted in `consume_in_flight`. It
    /// counts in `consume_requested` until its answer arrives, so `available`
    /// never offers its records to another request.
    fn send_consume(
        self: &Arc<Self>,
        mode: ConsumeMode,
        n: i64,
        wait: Duration,
    ) -> Option<Outcome> {
        self.consume_requested[mode.idx].fetch_add(n, Ordering::SeqCst);
        let url = format!(
            "{}/{}/{}/{}",
            self.cfg.consumer_url, mode.route, mode.topic, n
        );
        log(format!(
            "consume: sending {} {} {n}",
            mode.route, mode.topic
        ));
        self.send(url, wait, move |s, outcome| {
            log(format!(
                "consume: {} {} {n}: {outcome:?}",
                mode.route, mode.topic
            ));
            s.consume_in_flight.fetch_sub(1, Ordering::SeqCst);
            s.consume_requested[mode.idx].fetch_sub(n, Ordering::SeqCst);
            let ok = matches!(outcome, Outcome::Ok);
            let details =
                json!({"mode": mode.route, "records": n, "outcome": format!("{outcome:?}")});
            if mode.idx == 0 {
                assert_sometimes!(
                    ok,
                    "a consume request completes: exactly_once_pass_through_consumer",
                    &details
                );
            } else {
                assert_sometimes!(
                    ok,
                    "a consume request completes: atleast_once_pass_through_consumer",
                    &details
                );
            }
            assert_sometimes!(!ok, "a consume request fails or gets no answer", &details);
        })
    }

    // ---- guarantee checks --------------------------------------------------
    // These checks reuse the assertion messages from the original test so
    // results line up with earlier runs.

    /// Checks that the consumer never reads an exactly-once record twice.
    fn check_exactly_once(&self) {
        let rows = self.pg.with(|c| {
            c.query(
                "SELECT id, producer_type, consumer_type, consumed_count FROM producer
                 WHERE consumed_count > 1 AND producer_type LIKE '%exactly_once%'
                 ORDER BY id LIMIT 50",
                &[],
            )
        });
        let Ok(rows) = rows else { return };
        let dupes: Vec<Value> = rows
            .iter()
            .map(|r| {
                json!({"id": r.get::<_, i32>(0), "producer_type": r.get::<_, Option<String>>(1),
                       "consumer_type": r.get::<_, Option<String>>(2), "consumed_count": r.get::<_, Option<i32>>(3)})
            })
            .collect();
        assert_always!(
            dupes.is_empty(),
            "Instances of exactly_once_producer produces more than once",
            &json!({"result": dupes})
        );
    }

    /// Checks that the consumer reads exactly-once records in the order the
    /// producer sent them. Kafka keeps messages in order within a partition and
    /// this topic has only one. The at-least-once topic makes no promise about
    /// order.
    fn check_order(&self) {
        let rows = self.pg.with(|c| {
            c.query(
                "SELECT id, produced_seq, consumed_seq FROM producer
                 WHERE producer_type LIKE '%exactly_once%'
                   AND produced_seq IS NOT NULL AND consumed_seq IS NOT NULL
                 ORDER BY consumed_seq",
                &[],
            )
        });
        let Ok(rows) = rows else { return };
        let rows: Vec<(i32, i64, i64)> = rows
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2)))
            .collect();
        let out_of_order: Vec<Value> = rows
            .windows(2)
            .filter(|w| w[1].1 < w[0].1)
            .take(20)
            .map(|w| json!({
                "consumed_first": {"id": w[0].0, "produced_seq": w[0].1, "consumed_seq": w[0].2},
                "consumed_next": {"id": w[1].0, "produced_seq": w[1].1, "consumed_seq": w[1].2},
            }))
            .collect();
        assert_always!(
            out_of_order.is_empty(),
            "Exactly-once topic is consumed in the order it was produced",
            &json!({"checked": rows.len(), "out_of_order": out_of_order})
        );
    }

    /// Reads every account until two reads in a row match. A single read can
    /// catch a transfer halfway through. Two matching reads cannot.
    /// A missing table counts as no accounts, since the consumer creates it on
    /// its first request.
    fn stable_scan(&self) -> Option<BTreeMap<String, f64>> {
        let scan = || {
            ddb_scan(&self.quick, &self.cfg.ddb_url)
                .ok()
                .map(Option::unwrap_or_default)
        };
        let mut prev = scan()?;
        for _ in 0..5 {
            let next = scan()?;
            if next == prev {
                return Some(next);
            }
            prev = next;
        }
        None
    }

    /// Checks that the total balance equals the starting funds of every account.
    /// Transfers only move money between accounts.
    fn check_balance(&self) {
        let Some(accounts) = self.stable_scan() else {
            return;
        };
        if accounts.is_empty() {
            return;
        }
        // Overdrafts are allowed (a refund can push a balance negative), so
        // this is only an exploration assertion.
        let (low_iban, low) = accounts
            .iter()
            .min_by(|a, b| a.1.total_cmp(b.1))
            .map(|(i, b)| (i.clone(), *b as i64))
            .unwrap_or_default();
        assert_sometimes_less_than!(
            low,
            0i64,
            "an account balance goes negative",
            &json!({"iban": low_iban})
        );
        let total: f64 = accounts.values().sum();
        let expected = (accounts.len() as i64 * INITIAL_FUNDING) as f64;
        assert_always!(
            total == expected,
            "Final total equals expected total",
            &json!({"finalTotal": total.to_string(), "expectedTotal": expected.to_string(),
                    "accounts": accounts.len()})
        );
    }

    /// Checks that every account in DynamoDB comes from a funding record the
    /// consumer has read. The driver reads DynamoDB first because the consumer
    /// marks a record as read before it applies it.
    fn check_ibans(&self) {
        let Ok(Some(accounts)) = ddb_scan(&self.quick, &self.cfg.ddb_url) else {
            return;
        };
        let funded = self.pg.with(|c| {
            c.query(
                "SELECT data::jsonb->>'iban' FROM producer
                 WHERE consumed_timestamp IS NOT NULL AND topic = '_banktest_fund_account'",
                &[],
            )
        });
        let Ok(funded) = funded else { return };
        let funded: HashSet<String> = funded.iter().filter_map(|r| r.get(0)).collect();
        let diff: Vec<&String> = accounts.keys().filter(|i| !funded.contains(*i)).collect();
        assert_always!(
            diff.is_empty(),
            "produced ibans match ibans in dynamo",
            &json!({"diff": diff.iter().take(50).collect::<Vec<_>>(), "count": diff.len()})
        );

        // B2m: the same, against every account the driver created (or may
        // have created) instead of the SUT's own bookkeeping.
        let mine: HashSet<String> = {
            let model = self.model.lock().unwrap_or_else(|e| e.into_inner());
            model
                .values()
                .filter_map(|r| match r.op() {
                    Some(Op::Fund { iban }) => Some(iban),
                    _ => None,
                })
                .collect()
        };
        let invented: Vec<&String> = accounts.keys().filter(|i| !mine.contains(*i)).collect();
        assert_always!(
            invented.is_empty(),
            "every account in DynamoDB was created by the driver",
            &json!({"invented": invented.iter().take(50).collect::<Vec<_>>(), "count": invented.len(),
                    "driver_accounts": mine.len()})
        );
    }

    // ---- the audit consumer (S1k, S4, S5) ------------------------------------

    /// Reads what's new in both topics and checks each record against the
    /// driver's model.
    fn audit(&self) {
        let Ok(mut audit) = self.audit.try_lock() else {
            return std::thread::sleep(IDLE);
        };
        let seen = audit.poll(Duration::from_millis(300), 2000);
        drop(audit);
        self.check_seen(&seen);
    }

    fn check_seen(&self, seen: &[kafka::Seen]) {
        if seen.is_empty() {
            return;
        }
        let eo_dupes: Vec<Value> = seen
            .iter()
            .filter(|r| r.topic == 0 && r.copies > 1)
            .map(|r| r.details())
            .collect();
        assert_always!(
            eo_dupes.is_empty(),
            "bankEO holds each record at most once",
            &json!({"duplicates": eo_dupes.iter().take(20).collect::<Vec<_>>(), "count": eo_dupes.len()})
        );
        let ao_dupe = seen.iter().find(|r| r.topic == 1 && r.copies > 1);
        assert_sometimes!(
            ao_dupe.is_some(),
            "bankAO holds a record more than once",
            &json!({"example": ao_dupe.map(|r| r.details())})
        );

        let mut phantoms = vec![];
        let mut corrupt = vec![];
        {
            let model = self.model.lock().unwrap_or_else(|e| e.into_inner());
            for r in seen {
                let known = r.id.and_then(|id| model.get(&id));
                match known {
                    // The key, the payload's id and the driver's model must agree.
                    None => phantoms.push(r.details()),
                    Some(_) if r.key != r.id => phantoms.push(r.details()),
                    Some(m) => {
                        if r.data.as_deref() != Some(m.data.as_str())
                            || r.kind.as_deref() != Some(m.kind)
                        {
                            corrupt.push(json!({"in_kafka": r.details(),
                                                "inserted": {"data": m.data, "kind": m.kind, "certain": m.certain}}));
                        }
                    }
                }
            }
        }
        assert_always!(
            phantoms.is_empty(),
            "every record in Kafka was inserted by the driver",
            &json!({"phantoms": phantoms.iter().take(20).collect::<Vec<_>>(), "count": phantoms.len()})
        );
        assert_always!(
            corrupt.is_empty(),
            "every record in Kafka carries the payload the driver inserted",
            &json!({"corrupt": corrupt.iter().take(20).collect::<Vec<_>>(), "count": corrupt.len()})
        );

        // The producer marks a row after the Kafka commit, so a record can be
        // in the log while its row still reads unproduced: the window in which
        // a producer stop duplicates an exactly-once record.
        let ids: Vec<i32> = seen.iter().filter_map(|r| r.id).collect();
        let unmarked = self.pg.with(|c| {
            c.query(
                "SELECT id FROM producer WHERE id = ANY($1) AND produced_timestamp IS NULL LIMIT 10",
                &[&ids],
            )
        });
        if let Ok(rows) = unmarked {
            let unmarked: Vec<i32> = rows.iter().map(|r| r.get(0)).collect();
            assert_sometimes!(
                !unmarked.is_empty(),
                "a record is in Kafka while its row is still unproduced",
                &json!({"ids": unmarked})
            );
        }
    }

    /// The whole-log version of the duplicate check, for the quiet system.
    fn check_audit_dupes(&self) {
        let dupes = self
            .audit
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .duplicates(0);
        assert_always!(
            dupes.is_empty(),
            "bankEO holds each record at most once",
            &json!({"duplicates": dupes.iter().take(20).map(|(id, c)| json!({"id": id, "copies": c})).collect::<Vec<_>>(),
                    "count": dupes.len()})
        );
    }

    /// S2k: bankEO holds records in the order the producer committed them. The
    /// producer sets `produced_seq` after each commit, under a service-wide
    /// lock, so offsets and `produced_seq` must rise together. A record with
    /// several copies is left to S1k, and a row last sent by an at-least-once
    /// request (after an unmarked exactly-once send) carries that later seq,
    /// so only exactly-once rows count.
    fn check_kafka_order(&self) {
        let entries: Vec<(i64, i32)> = {
            let audit = self.audit.lock().unwrap_or_else(|e| e.into_inner());
            audit
                .entries(0)
                .into_iter()
                .filter(|(_, id)| audit.copies(0, *id) == 1)
                .collect()
        };
        if entries.len() < 2 {
            return;
        }
        let ids: Vec<i32> = entries.iter().map(|(_, id)| *id).collect();
        let seqs = self.pg.with(|c| {
            c.query(
                "SELECT id, produced_seq FROM producer
                 WHERE id = ANY($1) AND produced_seq IS NOT NULL AND producer_type LIKE '/exactly_once%'",
                &[&ids],
            )
        });
        let Ok(seqs) = seqs else { return };
        let seqs: HashMap<i32, i64> = seqs.iter().map(|r| (r.get(0), r.get(1))).collect();
        let ordered: Vec<(i64, i32, i64)> = entries
            .iter()
            .filter_map(|(o, id)| seqs.get(id).map(|s| (*o, *id, *s)))
            .collect();
        let out_of_order: Vec<Value> = ordered
            .windows(2)
            .filter(|w| w[1].2 < w[0].2)
            .take(20)
            .map(|w| {
                json!({
                    "earlier": {"offset": w[0].0, "id": w[0].1, "produced_seq": w[0].2},
                    "later": {"offset": w[1].0, "id": w[1].1, "produced_seq": w[1].2},
                })
            })
            .collect();
        assert_always!(
            out_of_order.is_empty(),
            "bankEO holds records in the order the producer committed them",
            &json!({"checked": ordered.len(), "out_of_order": out_of_order})
        );
    }

    // ---- consumer groups ---------------------------------------------------

    /// Watches the SUT groups: a committed offset ahead of what the consumer
    /// recorded (the window where records get lost), and rebalances.
    fn check_offsets(&self) {
        for mode in CONSUME_MODES {
            let i = mode.idx;
            let (committed, change) = {
                let mut g = self.groups.lock().unwrap_or_else(|e| e.into_inner());
                (g.committed(i), g.change(i))
            };
            match change {
                Ok(change) => assert_sometimes!(
                    change.is_some(),
                    "a consumer group rebalances",
                    &json!({"change": change})
                ),
                Err(e) => log(format!("groups: {e}")),
            }
            let Ok(committed) = committed else { continue };
            // Read the committed offset first, then the state-tracker: a record
            // below the offset that still reads unconsumed was committed before
            // the consumer recorded it.
            let ids = self
                .audit
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .ids_before(i, committed, 200);
            if ids.is_empty() {
                continue;
            }
            let rows = self.pg.with(|c| {
                c.query(
                    "SELECT id FROM producer WHERE id = ANY($1) AND consumed_timestamp IS NULL LIMIT 10",
                    &[&ids],
                )
            });
            let Ok(rows) = rows else { continue };
            let unrecorded: Vec<i32> = rows.iter().map(|r| r.get(0)).collect();
            assert_sometimes!(
                !unrecorded.is_empty(),
                "a consumer group's committed offset is ahead of what it recorded",
                &json!({"group": kafka::GROUPS[i], "topic": kafka::TOPICS[i],
                        "committed": committed, "unrecorded": unrecorded})
            );
        }
    }

    // ---- state-tracker checks ----------------------------------------------

    /// S6: a record is consumed from the topic its producer mode writes to.
    fn check_routing(&self) {
        let rows = self.pg.with(|c| {
            c.query(
                "SELECT id, producer_type, consumer_type FROM producer
                 WHERE producer_type IS NOT NULL AND consumer_type IS NOT NULL
                   AND (producer_type LIKE '/exactly_once%') <> (consumer_type LIKE '/exactly_once%')
                 ORDER BY id LIMIT 20",
                &[],
            )
        });
        let Ok(rows) = rows else { return };
        let bad: Vec<Value> = rows
            .iter()
            .map(|r| {
                json!({"id": r.get::<_, i32>(0), "producer_type": r.get::<_, Option<String>>(1),
                            "consumer_type": r.get::<_, Option<String>>(2)})
            })
            .collect();
        assert_always!(
            bad.is_empty(),
            "a record is consumed only from the topic its producer mode writes to",
            &json!({"mismatched": bad})
        );
    }

    /// Exploration assertions that read the state-tracker.
    fn check_exploration(&self) {
        let dup = self.pg.with(|c| {
            c.query(
                "SELECT id, consumed_count FROM producer
                 WHERE consumed_count > 1 AND producer_type LIKE '/atleast_once%' LIMIT 1",
                &[],
            )
        });
        if let Ok(rows) = dup {
            assert_sometimes!(
                !rows.is_empty(),
                "an at-least-once record is consumed more than once",
                &json!({"example": rows.first().map(|r| json!({"id": r.get::<_, i32>(0), "consumed_count": r.get::<_, i32>(1)}))})
            );
        }

        if self.seen_transfer_before_fund.load(Ordering::Relaxed) {
            return;
        }
        let rows = self.pg.with(|c| {
            c.query(
                "SELECT id, consumed_seq FROM producer WHERE consumed_seq IS NOT NULL",
                &[],
            )
        });
        let Ok(rows) = rows else { return };
        let consumed: HashMap<i32, i64> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
        let model = self.model.lock().unwrap_or_else(|e| e.into_inner());
        let mut fund_seq: HashMap<String, i64> = HashMap::new();
        let mut transfers = vec![];
        for (id, seq) in &consumed {
            match model.get(id).and_then(Inserted::op) {
                Some(Op::Fund { iban }) => {
                    fund_seq.insert(iban, *seq);
                }
                Some(Op::Transfer { from, to, .. }) => transfers.push((*id, *seq, from, to)),
                None => {}
            }
        }
        drop(model);
        let early = transfers.iter().find_map(|(id, seq, from, to)| {
            [from, to]
                .into_iter()
                .find(|a| fund_seq.get(*a).is_none_or(|f| f > seq))
                .map(|a| json!({"transfer": id, "consumed_seq": seq, "account": a, "fund_consumed_seq": fund_seq.get(a)}))
        });
        if early.is_some() {
            self.seen_transfer_before_fund
                .store(true, Ordering::Relaxed);
        }
        assert_sometimes!(
            early.is_some(),
            "a transfer is consumed before its account's funding",
            &json!({"example": early})
        );
    }

    // ---- quiescent checks --------------------------------------------------

    /// S3a and S3b (and the original combined S3): every produced record was
    /// consumed. Each missing record says whether it is in Kafka and whether
    /// its consumer group committed past it, which tells "lost by Kafka" from
    /// "lost by the consumer".
    fn check_lost(&self, audit_caught_up: bool, cutoff: Option<i64>) {
        let Ok(missing) = self.produced_not_consumed(cutoff) else {
            return;
        };
        let committed: Vec<Option<i64>> = {
            let g = self.groups.lock().unwrap_or_else(|e| e.into_inner());
            (0..2).map(|i| g.committed(i).ok()).collect()
        };
        let audit = self.audit.lock().unwrap_or_else(|e| e.into_inner());
        let describe = |id: i32, ptype: &Option<String>| {
            let fam = if ptype
                .as_deref()
                .is_some_and(|t| t.starts_with("/exactly_once"))
            {
                0
            } else {
                1
            };
            let in_log: Vec<Value> = (0..2)
                .filter_map(|t| audit.first_offset(t, id).map(|o| json!({"topic": kafka::TOPICS[t], "offset": o, "copies": audit.copies(t, id)})))
                .collect();
            let past = audit
                .first_offset(fam, id)
                .zip(committed[fam])
                .map(|(o, c)| c > o);
            json!({"id": id, "producer_type": ptype, "in_kafka": in_log, "group_committed_past_it": past})
        };
        let (eo, ao): (Vec<_>, Vec<_>) = missing
            .iter()
            .partition(|(_, t)| t.as_deref().is_some_and(|t| t.starts_with("/exactly_once")));
        let ctx = json!({"audit_caught_up": audit_caught_up,
                         "produced_seq_cutoff": cutoff,
                         "produce_in_flight": self.produce_in_flight.load(Ordering::SeqCst),
                         "committed": {"bankEO (group 2)": committed[0], "bankAO (group 1)": committed[1]},
                         "audit_records": {"bankEO": audit.len(0), "bankAO": audit.len(1)}});
        assert_always!(
            eo.is_empty(),
            "no exactly-once record is lost",
            &json!({"count": eo.len(), "first": eo.iter().take(30).map(|(id, t)| describe(*id, t)).collect::<Vec<_>>(), "context": ctx})
        );
        assert_always!(
            ao.is_empty(),
            "no at-least-once record is lost",
            &json!({"count": ao.len(), "first": ao.iter().take(30).map(|(id, t)| describe(*id, t)).collect::<Vec<_>>(), "context": ctx})
        );
        assert_always!(
            missing.is_empty(),
            "Produced data matches consumed data after 30s of not producing and only consuming",
            &json!({"count": missing.len(),
                    "first": missing.iter().take(50).map(|(id, t)| json!({"id": id, "producer_type": t})).collect::<Vec<_>>()})
        );
    }

    /// B4 (and B3 through it): each account's balance equals 1000 if its
    /// funding record was consumed, plus incoming minus outgoing over consumed
    /// transfers, each counted as many times as it was consumed. Quiescent only:
    /// the consumer records a record before it applies it.
    fn check_replay(&self) {
        let Some(actual) = self.stable_scan() else {
            return log("replay: DynamoDB scan failed");
        };
        let rows = self.pg.with(|c| {
            c.query(
                "SELECT id, consumed_count FROM producer WHERE consumed_count > 0",
                &[],
            )
        });
        let Ok(rows) = rows else { return };
        let mut funded: HashSet<String> = HashSet::new();
        let mut delta: BTreeMap<String, i64> = BTreeMap::new();
        let mut touched: HashMap<String, Vec<Value>> = HashMap::new();
        let mut unknown = vec![];
        {
            let model = self.model.lock().unwrap_or_else(|e| e.into_inner());
            for r in &rows {
                let (id, count): (i32, i32) = (r.get(0), r.get(1));
                let note = |t: &mut HashMap<String, Vec<Value>>, a: &str, v: Value| {
                    let e = t.entry(a.to_string()).or_default();
                    if e.len() < 10 {
                        e.push(v);
                    }
                };
                match model.get(&id).and_then(Inserted::op) {
                    Some(Op::Fund { iban }) => {
                        note(
                            &mut touched,
                            &iban,
                            json!({"id": id, "fund": INITIAL_FUNDING, "consumed": count}),
                        );
                        delta.entry(iban.clone()).or_default();
                        funded.insert(iban);
                    }
                    Some(Op::Transfer { from, to, amount }) => {
                        let moved = amount * count as i64;
                        *delta.entry(from.clone()).or_default() -= moved;
                        *delta.entry(to.clone()).or_default() += moved;
                        let v = json!({"id": id, "from": from, "to": to, "amount": amount, "consumed": count});
                        note(&mut touched, &from, v.clone());
                        note(&mut touched, &to, v);
                    }
                    None => unknown.push(id),
                }
            }
        }
        let mut mismatches = vec![];
        let ibans: HashSet<&String> = delta.keys().chain(actual.keys()).collect();
        for iban in ibans {
            let expected = delta.get(iban).map(|d| {
                d + if funded.contains(iban) {
                    INITIAL_FUNDING
                } else {
                    0
                }
            });
            let got = actual.get(iban).copied();
            let same = match (expected, got) {
                (Some(e), Some(g)) => g.fract() == 0.0 && g as i64 == e,
                (None, None) => true,
                _ => false,
            };
            if !same {
                mismatches.push(json!({"iban": iban, "expected": expected, "actual": got,
                                       "funding_consumed": funded.contains(iban),
                                       "records": touched.get(iban)}));
            }
        }
        assert_sometimes!(
            true,
            "the balance replay check runs",
            &json!({"accounts": actual.len()})
        );
        assert_always!(
            mismatches.is_empty(),
            "each account's balance matches the records consumed",
            &json!({"count": mismatches.len(), "first": mismatches.iter().take(20).collect::<Vec<_>>(),
                    "consumed_ids_not_in_model": unknown.iter().take(20).collect::<Vec<_>>()})
        );
    }

    /// Reads both topics to their end in the quiet system and checks what
    /// arrived.
    fn audit_catch_up(&self) -> bool {
        let (done, seen) = self
            .audit
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .catch_up(Duration::from_secs(60));
        self.check_seen(&seen);
        if !done {
            log("eventually: the audit consumer did not reach the end of both topics in 60 s");
        }
        done
    }

    /// Asks the consumer for everything left on both topics, within the drain
    /// window.
    fn drain(self: &Arc<Self>) {
        let start = Instant::now();
        while start.elapsed() < DRAIN_WINDOW {
            let seen = self
                .audit
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .poll(Duration::from_millis(200), 5000);
            self.check_seen(&seen);
            let mut remaining = 0;
            for mode in CONSUME_MODES {
                let _reserve = self
                    .consume_reserve
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let Ok(left) = self.unconsumed(&mode) else {
                    continue;
                };
                remaining += left;
                let ask = match self.available(&mode) {
                    Ok(a) => a.min(100),
                    Err(e) => {
                        log(format!("eventually: drain of {}: {e}", mode.topic));
                        continue;
                    }
                };
                if ask > 0
                    && self.consume(mode, ask).is_none()
                    && self.consume_in_flight.load(Ordering::SeqCst) >= MAX_IN_FLIGHT
                {
                    log(format!(
                        "eventually: drain of {} waits: {MAX_IN_FLIGHT} consume calls still outstanding",
                        mode.topic
                    ));
                }
            }
            if remaining == 0 && self.produce_in_flight.load(Ordering::SeqCst) == 0 {
                break;
            }
            std::thread::sleep(Duration::from_secs(1));
        }
    }

    /// Waits for outstanding consume requests to return, up to `limit`.
    /// Waits for produce requests already sent. A request marks its rows
    /// produced only after its Kafka commit, so a drain that starts before
    /// it finishes sees no work and the rows look lost (D1).
    fn wait_produces(&self, limit: Duration) -> bool {
        let end = Instant::now() + limit;
        while self.produce_in_flight.load(Ordering::SeqCst) > 0 {
            if Instant::now() > end {
                return false;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        true
    }
    /// The highest `produced_seq` so far. Rows marked produced after the drain
    /// ends, by a request stuck past `wait_produces`, never had a chance to be
    /// drained, so the loss check leaves them out.
    fn produced_cutoff(&self) -> Result<i64, String> {
        self.pg.with(|c| {
            c.query_one("SELECT COALESCE(MAX(produced_seq), 0) FROM producer", &[])
                .map(|r| r.get::<_, i64>(0))
        })
    }
    fn wait_consumes(&self, limit: Duration) -> bool {
        let end = Instant::now() + limit;
        while self.consume_in_flight.load(Ordering::SeqCst) > 0 {
            if Instant::now() > end {
                return false;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        true
    }

    /// L3: with faults stopped, one consume request for a record that is
    /// waiting finishes within REQUEST_BOUND. A service that answers HTTP can
    /// still be wedged behind its lock. Runs before the drain, on records
    /// already waiting, so it can't be starved by L2's requests (D2). Returns
    /// the modes with nothing to consume, to try again after L2.
    fn check_consumes_complete(self: &Arc<Self>, modes: &[ConsumeMode]) -> Vec<ConsumeMode> {
        let mut skipped = vec![];
        for &mode in modes {
            let reserve = self
                .consume_reserve
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let avail = self.available(&mode);
            if !matches!(avail, Ok(a) if a > 0) {
                log(format!(
                    "eventually: L3 {} deferred, nothing to consume: {avail:?}",
                    mode.route
                ));
                skipped.push(mode);
                continue;
            }
            // Counted like any consume request, so the drain doesn't ask for
            // this record and the replay check waits for it. Not limited by
            // MAX_IN_FLIGHT: requests stuck since before faults stopped are
            // exactly what L3 is meant to catch.
            self.consume_in_flight.fetch_add(1, Ordering::SeqCst);
            let start = Instant::now();
            let outcome = self
                .send_consume(mode, 1, REQUEST_BOUND)
                .unwrap_or_else(|| Outcome::Unknown(format!("no answer within {REQUEST_BOUND:?}")));
            drop(reserve);
            log(format!(
                "eventually: L3 {}: {outcome:?} in {:?}",
                mode.route,
                start.elapsed()
            ));
            let ok = matches!(outcome, Outcome::Ok);
            let details = json!({"mode": mode.route, "outcome": format!("{outcome:?}"),
                                 "secs": start.elapsed().as_secs_f64(),
                                 "consume_in_flight": self.consume_in_flight.load(Ordering::SeqCst)});
            if mode.idx == 0 {
                assert_always!(
                    ok,
                    "a consume request completes once faults stop: exactly_once_pass_through_consumer",
                    &details
                );
            } else {
                assert_always!(
                    ok,
                    "a consume request completes once faults stop: atleast_once_pass_through_consumer",
                    &details
                );
            }
        }
        skipped
    }

    /// L2: with faults stopped, one small request to every produce mode
    /// finishes within REQUEST_BOUND. Then L3 for the consume modes that had
    /// nothing to consume before the drain, on the records L2 produced.
    fn check_produces_complete(self: &Arc<Self>, deferred: &[ConsumeMode]) {
        let bounded = agent(REQUEST_BOUND);
        for mode in PRODUCE_MODES {
            // Give the request a record to send.
            let k = self.next_account.fetch_add(1, Ordering::SeqCst);
            let iban = format!("GB00LAST{k:014}");
            let inserted = self.insert(&[(fund_record(&iban, "000000000", "LASTGBXXXXX"), FUND)]);
            if inserted.is_ok() {
                self.accounts
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(iban);
            }
            let start = Instant::now();
            let url = format!("{}/{}/{}/1", self.cfg.producer_url, mode.route, mode.topic);
            let outcome = post(&bounded, &url);
            log(format!(
                "eventually: L2 {}: {outcome:?} in {:?}",
                mode.route,
                start.elapsed()
            ));
            let ok = matches!(outcome, Outcome::Ok);
            let details = json!({"mode": mode.route, "outcome": format!("{outcome:?}"),
                                 "secs": start.elapsed().as_secs_f64(), "insert": format!("{inserted:?}"),
                                 "produce_in_flight": self.produce_in_flight.load(Ordering::SeqCst)});
            match mode.idx {
                0 => assert_always!(
                    ok,
                    "a produce request completes once faults stop: exactly_once_single",
                    &details
                ),
                1 => assert_always!(
                    ok,
                    "a produce request completes once faults stop: exactly_once_batch",
                    &details
                ),
                2 => assert_always!(
                    ok,
                    "a produce request completes once faults stop: atleast_once_single",
                    &details
                ),
                _ => assert_always!(
                    ok,
                    "a produce request completes once faults stop: atleast_once_batch",
                    &details
                ),
            }
        }

        if deferred.is_empty() {
            return;
        }
        // Let the at-least-once group commit, and the audit consumer see the
        // new records, so `available` can count them.
        std::thread::sleep(AUTO_COMMIT_INTERVAL + Duration::from_secs(1));
        self.audit_catch_up();
        for mode in self.check_consumes_complete(deferred) {
            log(format!(
                "eventually: L3 {} skipped, nothing to consume after L2",
                mode.route
            ));
        }
    }

    /// Rows marked produced and never consumed. With a cutoff, only rows
    /// marked by then count.
    fn produced_not_consumed(
        &self,
        cutoff: Option<i64>,
    ) -> Result<Vec<(i32, Option<String>)>, String> {
        self.pg.with(|c| {
            c.query(
                "SELECT id, producer_type FROM producer
                 WHERE produced_timestamp IS NOT NULL AND consumed_timestamp IS NULL
                   AND ($1::BIGINT IS NULL OR produced_seq IS NULL OR produced_seq <= $1)
                 ORDER BY id",
                &[&cutoff],
            )
            .map(|rows| rows.iter().map(|r| (r.get(0), r.get(1))).collect())
        })
    }

    // ---- eventually --------------------------------------------------------

    fn eventually(self: &Arc<Self>) {
        let Ok(_guard) = self.eventually.try_lock() else {
            return;
        };
        self.quiescing.store(true, Ordering::SeqCst);
        log(format!(
            "eventually: starting after {:?} of workload",
            self.started.elapsed()
        ));

        if let Ok(stop) = std::env::var("ANTITHESIS_STOP_FAULTS") {
            match std::process::Command::new(&stop).arg("3600").status() {
                Ok(s) => log(format!("eventually: stopped faults ({s})")),
                Err(e) => log(format!("eventually: {stop} failed: {e}")),
            }
        }

        let down = self.wait_ready(Some(Instant::now() + RECOVERY_DEADLINE));
        log("eventually: assertions start");
        assert_always!(
            down.is_empty(),
            "the system recovers once faults stop",
            &json!({"not_serving": down})
        );
        if down.is_empty() {
            // L3 first, on records already waiting: a stuck consumer is then
            // checked even when L2's requests use up the timeline (D2).
            let deferred = self.check_consumes_complete(&CONSUME_MODES);
            // Producing has stopped, but requests already sent may still mark
            // rows produced. Let them finish (bounded: a stuck producer is L2's
            // to report), then read everything left on both topics and check
            // every guarantee in the quiet system.
            let produces_done = self.wait_produces(REQUEST_BOUND);
            if !produces_done {
                log(format!(
                    "eventually: {} produce requests still outstanding after {REQUEST_BOUND:?}; draining anyway",
                    self.produce_in_flight.load(Ordering::SeqCst)
                ));
            }
            let left: Vec<i64> = CONSUME_MODES
                .iter()
                .map(|m| self.unconsumed(m).unwrap_or(0))
                .collect();
            assert_sometimes!(
                left[0] > 0 && left[1] > 0,
                "the drain starts with records still on both topics",
                &json!({"bankEO": left[0], "bankAO": left[1]})
            );
            self.drain();
            let cutoff = self.produced_cutoff().ok();
            // A consume request records each record before it applies it, so
            // let outstanding requests finish before reading balances.
            let consumes_done = self.wait_consumes(DRAIN_WINDOW);
            let caught_up = self.audit_catch_up();
            self.check_lost(caught_up, cutoff);
            self.check_exactly_once();
            self.check_audit_dupes();
            self.check_order();
            self.check_kafka_order();
            self.check_routing();
            self.check_balance();
            self.check_ibans();
            if consumes_done {
                self.check_replay();
            } else {
                log(
                    "eventually: replay check skipped: consume requests still outstanding (see L3)",
                );
            }
            self.check_produces_complete(&deferred);
        }
        log("eventually: ending the timeline");
        std::process::exit(0);
    }
}

// ---------------------------------------------------------------------------
// The state machine
// ---------------------------------------------------------------------------

struct Driver {
    s: Arc<Shared>,
    eventually_enabled: bool,
}

fn fund_record(iban: &str, aba: &str, swift11: &str) -> Value {
    json!({"iban": iban, "aba": aba, "swift11": swift11, "bank_country": "GB", "amount": INITIAL_FUNDING})
}

fn digits(tc: &TestCase, n: usize) -> String {
    (0..n)
        .map(|_| char::from(b'0' + tc.draw(gs::integers::<u8>().max_value(9))))
        .collect()
}

fn letters(tc: &TestCase, n: usize) -> String {
    (0..n)
        .map(|_| char::from(b'A' + tc.draw(gs::integers::<u8>().max_value(25))))
        .collect()
}

#[hegel::concurrent_state_machine]
impl Driver {
    /// Creates new accounts. Each one starts with INITIAL_FUNDING once the
    /// consumer reads its record.
    #[rule(weight = 2)]
    fn insert_accounts(&self, tc: TestCase) {
        let n = tc.draw(gs::integers::<usize>().min_value(1).max_value(10));
        if self.s.quiescing.load(Ordering::SeqCst)
            || self
                .s
                .accounts
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len()
                >= MAX_ACCOUNTS
            || self.s.backlog().map_or(true, |b| b > MAX_BACKLOG)
        {
            return std::thread::sleep(IDLE);
        }
        let mut rows = vec![];
        let mut ibans = vec![];
        for _ in 0..n {
            // The counter is used as the account number so no two IBANs match.
            let k = self.s.next_account.fetch_add(1, Ordering::SeqCst);
            let iban = format!("GB{}{}{:014}", digits(&tc, 2), letters(&tc, 4), k);
            let swift = format!("{}GB{}XXX", letters(&tc, 4), letters(&tc, 2));
            rows.push((fund_record(&iban, &digits(&tc, 9), &swift), FUND));
            ibans.push(iban);
        }
        if self.s.insert(&rows).is_ok() {
            self.s
                .accounts
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend(ibans);
        }
    }

    /// Creates transfers between two different existing accounts (Q4:
    /// self-transfers are not valid input). Some accounts may not have
    /// received their starting funds yet.
    #[rule(weight = 3)]
    fn insert_transfers(&self, tc: TestCase) {
        let accounts = self
            .s
            .accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if accounts.len() < 2
            || self.s.quiescing.load(Ordering::SeqCst)
            || self.s.backlog().map_or(true, |b| b > MAX_BACKLOG)
        {
            return std::thread::sleep(IDLE);
        }
        let n = tc.draw(gs::integers::<usize>().min_value(1).max_value(20));
        let pick = |tc: &TestCase| -> usize {
            // Pick the newest accounts more often because their starting funds
            // are the most likely to still be on the way.
            let recent = tc.draw(gs::weighted_booleans(0.3));
            let lo = if recent {
                accounts.len().saturating_sub(10)
            } else {
                0
            };
            tc.draw(
                gs::integers::<usize>()
                    .min_value(lo)
                    .max_value(accounts.len() - 1),
            )
        };
        let rows: Vec<(Value, &'static str)> = (0..n)
            .map(|_| {
                let from = pick(&tc);
                let mut to = pick(&tc);
                if to == from {
                    to = (from + 1) % accounts.len();
                }
                let amount = tc.draw(gs::integers::<i64>().min_value(0).max_value(99));
                (
                    json!({"from": accounts[from], "to": accounts[to], "amount": amount}),
                    TRANSFER,
                )
            })
            .collect();
        let _ = self.s.insert(&rows);
    }

    #[rule(weight = 4)]
    fn produce(&self, tc: TestCase) {
        let mode = tc.draw(gs::sampled_from(PRODUCE_MODES.to_vec()));
        let n = tc.draw(gs::integers::<i64>().min_value(1).max_value(100));
        if self.s.quiescing.load(Ordering::SeqCst) {
            return;
        }
        if let Some(o) = self.s.produce(mode, n) {
            tc.note(&format!("produce {} {n}: {o:?}", mode.route));
        }
    }

    #[rule(weight = 4)]
    fn consume(&self, tc: TestCase) {
        let mode = tc.draw(gs::sampled_from(CONSUME_MODES.to_vec()));
        // Ask only for records that are waiting to be read.
        if self.s.quiescing.load(Ordering::SeqCst) {
            return;
        }
        let _reserve = self
            .s
            .consume_reserve
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let avail = match self.s.available(&mode) {
            Ok(a) => a,
            Err(e) => {
                drop(_reserve);
                log(format!("consume: counting available records: {e}"));
                return std::thread::sleep(IDLE);
            }
        };
        // Leave one record on the topic for L3, which runs before the drain on
        // a record already waiting. Without it the consumer has usually caught
        // up by the final check, and L3 falls back to L2's records, which
        // finding 1 often stops. The drain reads the record left here.
        let avail = avail - 1;
        if avail <= 0 {
            drop(_reserve);
            return std::thread::sleep(IDLE);
        }
        let n = tc.draw(gs::integers::<i64>().min_value(1).max_value(avail.min(100)));
        if let Some(o) = self.s.consume(mode, n) {
            tc.note(&format!("consume {} {n}: {o:?}", mode.route));
        }
    }

    #[rule]
    fn check_exactly_once(&self, _: TestCase) {
        self.s.check_exactly_once();
    }

    #[rule]
    fn check_order(&self, _: TestCase) {
        self.s.check_order();
    }

    #[rule]
    fn check_balance(&self, _: TestCase) {
        self.s.check_balance();
    }

    #[rule]
    fn check_ibans(&self, _: TestCase) {
        self.s.check_ibans();
    }

    #[rule(weight = 3)]
    fn audit(&self, _: TestCase) {
        self.s.audit();
    }

    #[rule]
    fn check_kafka_order(&self, _: TestCase) {
        self.s.check_kafka_order();
    }

    #[rule]
    fn check_offsets(&self, _: TestCase) {
        self.s.check_offsets();
    }

    #[rule]
    fn check_routing(&self, _: TestCase) {
        self.s.check_routing();
    }

    #[rule]
    fn check_exploration(&self, _: TestCase) {
        self.s.check_exploration();
    }

    #[rule]
    fn eventually(&self, tc: TestCase) {
        let calls = self.s.eventually_calls.fetch_add(1, Ordering::Relaxed) + 1;
        if calls % 1000 == 0 {
            log(format!(
                "{calls} eventually-rule calls after {:?}",
                self.s.started.elapsed()
            ));
        }
        if self.eventually_enabled && tc.draw(gs::weighted_booleans(0.001)) {
            self.s.eventually();
        }
    }
}

#[hegel::main(phases = [hegel::Phase::Generate])]
fn main(tc: TestCase) {
    antithesis_init();
    let s = SHARED
        .get_or_init(|| {
            let cfg = Config::from_env();
            let brokers = cfg.kafka.join(",");
            // Creating a Kafka client doesn't connect, so this works before the
            // brokers are up.
            let audit = kafka::Audit::new(&brokers).expect("audit consumer");
            let groups = kafka::Groups::new(&brokers).expect("group observer");
            Arc::new(Shared {
                pg: Pg {
                    conn: cfg.pg.clone(),
                    pool: Mutex::new(vec![]),
                },
                cfg,
                quick: agent(Duration::from_secs(5)),
                slow: agent(REQUEST_TIMEOUT),
                accounts: Mutex::new(vec![]),
                next_account: AtomicI64::new(0),
                model: Mutex::new(BTreeMap::new()),
                next_id: AtomicI32::new(1),
                audit: Mutex::new(audit),
                groups: Mutex::new(groups),
                produce_failed_last: Default::default(),
                seen_transfer_before_fund: AtomicBool::new(false),
                produce_in_flight: AtomicUsize::new(0),
                consume_in_flight: AtomicUsize::new(0),
                consume_requested: [AtomicI64::new(0), AtomicI64::new(0)],
                quiescing: AtomicBool::new(false),
                eventually: Mutex::new(()),
                consume_reserve: Mutex::new(()),
                eventually_calls: AtomicI64::new(0),
                started: Instant::now(),
            })
        })
        .clone();

    // Wait for every service, create the database table, and then tell
    // Antithesis that setup is complete.
    s.wait_ready(None);
    s.create_schema();
    s.create_topics();
    lifecycle::setup_complete(&json!({"message": "data-streaming pipeline ready"}));
    log("setup complete; waiting for /workload-active");
    while !std::path::Path::new("/workload-active").exists() {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_reachable!("the workload starts", &json!({}));
    log("workload active");

    // EVENTUALLY_DISABLED turns the final check off for local runs.
    // EVENTUALLY_AFTER_SECS runs it once after that many seconds.
    let eventually_enabled = std::env::var("EVENTUALLY_DISABLED").map_or(true, |v| v.is_empty());
    if let Some(secs) = std::env::var("EVENTUALLY_AFTER_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        let s2 = s.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(secs));
            s2.eventually();
        });
    }

    machine(Driver {
        s,
        eventually_enabled,
    })
    .steps(i64::MAX)
    .min_concurrency(2)
    .max_concurrency(6)
    .run_concurrent(tc);
}
