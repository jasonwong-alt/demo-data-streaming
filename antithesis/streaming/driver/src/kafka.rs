//! The driver's own view of Kafka. These clients never join the SUT's
//! consumer groups and never commit an offset, so the system under test
//! behaves the same with or without them.
//!
//! - `ensure_topics` creates `bankEO` and `bankAO` at setup (1 partition,
//!   RF=3, min.insync.replicas=2) instead of leaving them to auto-creation,
//!   and warns if either topic has another layout or min.insync.replicas.
//! - `Audit` reads both topics from the beginning, `bankEO` with
//!   `read_committed`, and keeps what is really in the log: which ids, at which
//!   offsets, how many copies, and their payloads.
//! - `Groups` reads the committed offsets and the membership of the SUT's
//!   consumer groups (`2` reads bankEO, `1` reads bankAO).

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// Index 0 is the exactly-once topic and index 1 the at-least-once topic,
/// matching `CONSUME_MODES[i].idx` in main.rs.
pub const TOPICS: [&str; 2] = ["bankEO", "bankAO"];
/// The SUT consumer group that reads `TOPICS[i]`.
pub const GROUPS: [&str; 2] = ["2", "1"];
const TIMEOUT: Duration = Duration::from_secs(5);

/// Creates both topics if they don't exist and checks their layout. Returns a
/// description of what Kafka reports, or an error to retry on.
pub fn ensure_topics(brokers: &str) -> Result<String, String> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .map_err(|e| format!("admin client: {e}"))?;
    let new: Vec<NewTopic> = TOPICS
        .iter()
        .map(|t| NewTopic::new(t, 1, TopicReplication::Fixed(3)).set("min.insync.replicas", "2"))
        .collect();
    let opts = AdminOptions::new()
        .operation_timeout(Some(Duration::from_secs(30)))
        .request_timeout(Some(Duration::from_secs(30)));
    let results = futures_executor::block_on(admin.create_topics(&new, &opts))
        .map_err(|e| format!("create topics: {e}"))?;
    for r in results {
        match r {
            Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((t, code)) => return Err(format!("create {t}: {code}")),
        }
    }
    let mut desc = vec![];
    for t in TOPICS {
        let md = admin
            .inner()
            .fetch_metadata(Some(t), TIMEOUT)
            .map_err(|e| format!("metadata {t}: {e}"))?;
        let topic = md
            .topics()
            .first()
            .ok_or(format!("metadata {t}: missing"))?;
        if let Some(e) = topic.error() {
            return Err(format!("metadata {t}: {e:?}"));
        }
        let parts = topic.partitions();
        if parts.is_empty() {
            return Err(format!("metadata {t}: no partitions yet"));
        }
        let rf = parts[0].replicas().len();
        if parts.len() != 1 || rf != 3 {
            // A topic created earlier with another layout can't be fixed here.
            desc.push(format!(
                "WARNING {t}: {} partitions, RF={rf}; the properties assume 1 partition and RF=3",
                parts.len()
            ));
        } else {
            desc.push(format!("{t}: 1 partition, RF=3, isr={:?}", parts[0].isr()));
        }
    }
    // A topic that already existed keeps its own min.insync.replicas, which
    // create_topics doesn't change. With 1, acks=all means one copy.
    let specs: Vec<ResourceSpecifier> =
        TOPICS.iter().map(|t| ResourceSpecifier::Topic(t)).collect();
    let configs = futures_executor::block_on(admin.describe_configs(&specs, &opts))
        .map_err(|e| format!("describe configs: {e}"))?;
    for (t, r) in TOPICS.iter().zip(configs) {
        let r = r.map_err(|e| format!("describe configs {t}: {e}"))?;
        let min_isr = r.get("min.insync.replicas").and_then(|e| e.value.clone());
        match min_isr.as_deref() {
            Some("2") => desc.push(format!("{t}: min.insync.replicas=2")),
            other => desc.push(format!(
                "WARNING {t}: min.insync.replicas={}; the properties assume 2",
                other.unwrap_or("unknown")
            )),
        }
    }
    Ok(desc.join("; "))
}

/// One record as the audit consumer read it.
#[derive(Debug, Clone)]
pub struct Seen {
    pub topic: usize,
    pub offset: i64,
    /// The message key parsed as a row id.
    pub key: Option<i32>,
    /// The `id` field of the payload.
    pub id: Option<i32>,
    /// The `data` field of the payload: the row's record as inserted.
    pub data: Option<String>,
    /// The `topic` field of the payload: the record type.
    pub kind: Option<String>,
    /// How many copies of this id the topic holds, this one included.
    pub copies: u32,
}

impl Seen {
    pub fn details(&self) -> Value {
        json!({"topic": TOPICS[self.topic], "offset": self.offset, "key": self.key,
               "id": self.id, "kind": self.kind, "data": self.data, "copies": self.copies})
    }
}

#[derive(Default)]
struct TopicLog {
    /// (offset, id) in offset order.
    entries: Vec<(i64, Option<i32>)>,
    copies: HashMap<i32, u32>,
    first_offset: HashMap<i32, i64>,
    /// The last event from this topic's consumer was end-of-partition.
    at_eof: bool,
}

pub struct Audit {
    consumers: [BaseConsumer; 2],
    logs: [TopicLog; 2],
}

impl Audit {
    pub fn new(brokers: &str) -> Result<Self, String> {
        let make = |i: usize| -> Result<BaseConsumer, String> {
            let c: BaseConsumer = ClientConfig::new()
                .set("bootstrap.servers", brokers)
                .set("group.id", format!("antithesis-audit-{}", TOPICS[i]))
                .set("enable.auto.commit", "false")
                .set("enable.auto.offset.store", "false")
                .set("enable.partition.eof", "true")
                .set("isolation.level", "read_committed")
                // Never jump: an out-of-range position is an error to report,
                // not a reason to reread the topic.
                .set("auto.offset.reset", "error")
                .create()
                .map_err(|e| format!("audit consumer: {e}"))?;
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition_offset(TOPICS[i], 0, Offset::Beginning)
                .map_err(|e| format!("audit assign: {e}"))?;
            c.assign(&tpl).map_err(|e| format!("audit assign: {e}"))?;
            Ok(c)
        };
        Ok(Audit {
            consumers: [make(0)?, make(1)?],
            logs: Default::default(),
        })
    }

    /// Reads for at most `budget`, up to `max` records, and returns them.
    pub fn poll(&mut self, budget: Duration, max: usize) -> Vec<Seen> {
        let deadline = Instant::now() + budget;
        let mut out = vec![];
        let mut idle = [false; 2];
        while out.len() < max && Instant::now() < deadline && !(idle[0] && idle[1]) {
            for i in 0..2 {
                match self.consumers[i].poll(Duration::from_millis(50)) {
                    None => idle[i] = true,
                    Some(Ok(m)) => {
                        idle[i] = false;
                        let key = m
                            .key()
                            .and_then(|k| std::str::from_utf8(k).ok())
                            .and_then(|k| k.trim().parse::<i32>().ok());
                        let payload: Option<Value> =
                            m.payload().and_then(|p| serde_json::from_slice(p).ok());
                        let field = |f: &str| payload.as_ref().and_then(|p| p.get(f)).cloned();
                        let id = field("id").and_then(|v| v.as_i64()).map(|v| v as i32);
                        let log = &mut self.logs[i];
                        log.at_eof = false;
                        log.entries.push((m.offset(), id.or(key)));
                        let copies = match id.or(key) {
                            Some(id) => {
                                log.first_offset.entry(id).or_insert(m.offset());
                                let c = log.copies.entry(id).or_insert(0);
                                *c += 1;
                                *c
                            }
                            None => 1,
                        };
                        out.push(Seen {
                            topic: i,
                            offset: m.offset(),
                            key,
                            id,
                            data: field("data").and_then(|v| v.as_str().map(str::to_string)),
                            kind: field("topic").and_then(|v| v.as_str().map(str::to_string)),
                            copies,
                        });
                    }
                    Some(Err(KafkaError::PartitionEOF(_))) => {
                        idle[i] = true;
                        self.logs[i].at_eof = true;
                    }
                    Some(Err(e)) => {
                        idle[i] = true;
                        println!("driver: audit {}: {e}", TOPICS[i]);
                    }
                }
            }
        }
        out
    }

    /// Reads until both topics are at their end and nothing new arrives for a
    /// moment, or until the deadline. Meant for the quiet system only.
    pub fn catch_up(&mut self, deadline: Duration) -> (bool, Vec<Seen>) {
        let end = Instant::now() + deadline;
        let mut all = vec![];
        let mut quiet_since = Instant::now();
        while Instant::now() < end {
            let got = self.poll(Duration::from_millis(500), 5000);
            if !got.is_empty() {
                quiet_since = Instant::now();
                all.extend(got);
            } else if self.logs.iter().all(|l| l.at_eof)
                && quiet_since.elapsed() > Duration::from_millis(1500)
            {
                return (true, all);
            }
        }
        (false, all)
    }

    pub fn copies(&self, topic: usize, id: i32) -> u32 {
        self.logs[topic].copies.get(&id).copied().unwrap_or(0)
    }

    pub fn first_offset(&self, topic: usize, id: i32) -> Option<i64> {
        self.logs[topic].first_offset.get(&id).copied()
    }

    /// The number of records at or after `offset`.
    pub fn count_from(&self, topic: usize, offset: i64) -> i64 {
        let e = &self.logs[topic].entries;
        (e.len() - e.partition_point(|(o, _)| *o < offset)) as i64
    }

    /// The ids of up to `n` records just before `offset`.
    pub fn ids_before(&self, topic: usize, offset: i64, n: usize) -> Vec<i32> {
        let e = &self.logs[topic].entries;
        let end = e.partition_point(|(o, _)| *o < offset);
        e[end.saturating_sub(n)..end]
            .iter()
            .filter_map(|(_, id)| *id)
            .collect()
    }

    /// (offset, id) of every record in the topic, in offset order.
    pub fn entries(&self, topic: usize) -> Vec<(i64, i32)> {
        self.logs[topic]
            .entries
            .iter()
            .filter_map(|(o, id)| id.map(|id| (*o, id)))
            .collect()
    }

    /// Every id the topic holds more than once, with its copy count.
    pub fn duplicates(&self, topic: usize) -> Vec<(i32, u32)> {
        let mut d: Vec<(i32, u32)> = self.logs[topic]
            .copies
            .iter()
            .filter(|(_, c)| **c > 1)
            .map(|(i, c)| (*i, *c))
            .collect();
        d.sort();
        d
    }

    pub fn len(&self, topic: usize) -> usize {
        self.logs[topic].entries.len()
    }
}

/// Reads the SUT groups' state without joining them: these consumers never
/// subscribe, so they never become members, and never commit.
pub struct Groups {
    consumers: [BaseConsumer; 2],
    last: [Option<(String, Vec<String>)>; 2],
}

impl Groups {
    pub fn new(brokers: &str) -> Result<Self, String> {
        let make = |i: usize| -> Result<BaseConsumer, String> {
            ClientConfig::new()
                .set("bootstrap.servers", brokers)
                .set("group.id", GROUPS[i])
                .set("enable.auto.commit", "false")
                .set("enable.auto.offset.store", "false")
                .create()
                .map_err(|e| format!("group observer: {e}"))
        };
        Ok(Groups {
            consumers: [make(0)?, make(1)?],
            last: [None, None],
        })
    }

    /// The group's committed offset on its topic: the next offset its consumer
    /// will read after a restart. A group with no commit starts at 0, because
    /// the SUT consumers use `auto.offset.reset=earliest`.
    pub fn committed(&self, i: usize) -> Result<i64, String> {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition(TOPICS[i], 0);
        let got = self.consumers[i]
            .committed_offsets(tpl, TIMEOUT)
            .map_err(|e| format!("committed offsets of group {}: {e}", GROUPS[i]))?;
        match got.find_partition(TOPICS[i], 0).map(|p| p.offset()) {
            Some(Offset::Offset(n)) => Ok(n),
            Some(Offset::Invalid) | None => Ok(0),
            Some(o) => Err(format!(
                "group {}: unexpected committed offset {o:?}",
                GROUPS[i]
            )),
        }
    }

    /// Returns the group's previous and current (state, members) when either
    /// changed since the last call. The first call only records them.
    pub fn change(&mut self, i: usize) -> Result<Option<Value>, String> {
        let list = self.consumers[i]
            .client()
            .fetch_group_list(Some(GROUPS[i]), TIMEOUT)
            .map_err(|e| format!("list group {}: {e}", GROUPS[i]))?;
        let Some(g) = list.groups().first() else {
            return Ok(None);
        };
        let mut members: Vec<String> = g.members().iter().map(|m| m.id().to_string()).collect();
        members.sort();
        let now = (g.state().to_string(), members);
        let prev = self.last[i].replace(now.clone());
        Ok(match prev {
            Some(p) if p != now => Some(json!({
                "group": GROUPS[i], "topic": TOPICS[i],
                "before": {"state": p.0, "members": p.1},
                "after": {"state": now.0, "members": now.1},
            })),
            _ => None,
        })
    }
}
