//! Built-in Kafka connector (`rdkafka`).
//!
//! A Kafka topic is exposed as a read-only table whose rows are the
//! messages: columns `key`, `value`, `timestamp`, `partition`, `offset`.
//! The connector can also be used for writes via `execute()` which
//! produces a single message to the topic.
//!
//! Row building goes through the shared [`crate::rowset`] module.

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use rdkafka::consumer::{Consumer, BaseConsumer};
use rdkafka::producer::BaseProducer;
use rdkafka::ClientConfig;
use rdkafka::Message;
use rdkafka::consumer::EmptyConsumerContext;
use rdkafka::producer::EmptyProducerContext;

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value};

type KafkaConsumer = BaseConsumer<EmptyConsumerContext>;
type KafkaProducer = BaseProducer<EmptyProducerContext>;

pub struct KafkaConnector {
    name: String,
    brokers: String,
    topic: String,
    group_id: String,
}

impl KafkaConnector {
    pub fn open(conninfo: &str) -> Result<Self> {
        let fields = parse_kv_conninfo(conninfo)?;
        let brokers = fields.get("brokers").cloned().unwrap_or_default();
        let topic = fields.get("topic").cloned().unwrap_or_default();
        let group_id = fields.get("group_id").cloned().unwrap_or_else(|| "bdata".to_string());

        let (brokers, topic) = if brokers.is_empty() {
            let parts: Vec<&str> = conninfo.split('/').collect();
            if parts.len() >= 2 {
                (parts[0].trim().to_string(), parts[1].trim().to_string())
            } else {
                anyhow::bail!("kafka conninfo needs brokers= and topic=, or host:port/topic");
            }
        } else {
            (brokers, topic)
        };
        if topic.is_empty() {
            anyhow::bail!("kafka conninfo missing topic");
        }

        // Probe: create a consumer and fetch metadata for the topic.
        let consumer: KafkaConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", &group_id)
            .set("enable.auto.commit", "false")
            .set("session.timeout.ms", "6000")
            .create()
            .with_context(|| format!("creating kafka consumer for {brokers}"))?;
        let metadata = consumer.fetch_metadata(Some(topic.as_str()), 5000)
            .with_context(|| format!("fetching kafka topic metadata for {topic}"))?;
        drop(consumer);

        let mut found = false;
        for t in metadata.topics() {
            if t.name() == topic {
                found = true;
                break;
            }
        }
        if !found {
            anyhow::bail!("kafka topic {topic} not found on {brokers}");
        }

        Ok(Self { name: "kafka".to_string(), brokers, topic, group_id })
    }

    fn consumer(&self) -> Result<KafkaConsumer> {
        ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("group.id", &self.group_id)
            .set("enable.auto.commit", "false")
            .set("session.timeout.ms", "6000")
            .create()
            .with_context(|| format!("creating kafka consumer for {}", self.brokers))
    }

    fn producer(&self) -> Result<KafkaProducer> {
        ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("message.timeout.ms", "5000")
            .create()
            .with_context(|| format!("creating kafka producer for {}", self.brokers))
    }

    fn scan_cols(
        &self,
        _table: &str,
        cols: &[(String, LType)],
        _filters: &[String],
        limit: Option<usize>,
    ) -> Result<RecordBatch> {
        let consumer = self.consumer()?;
        consumer.subscribe(&[&self.topic])?;

        let mut builder = TableBuilder::new(cols);
        let ncol = cols.len();
        let mut count = 0usize;
        let max_poll_ms: i32 = 5000;

        loop {
            match consumer.poll(max_poll_ms) {
                Some(Err(e)) => {
                    continue;
                }
                Some(Ok(msg)) => {
                    for i in 0..ncol {
                        let v = match cols[i].1 {
                            LType::Text => {
                                let s = match i {
                                    0 => msg.key().map(|k| String::from_utf8_lossy(k).to_string()).unwrap_or_default(),
                                    1 => String::from_utf8_lossy(msg.payload().unwrap_or(&[])).to_string(),
                                    2 => msg.timestamp().to_millis().map(|m| m.to_string()).unwrap_or_default(),
                                    3 => format!("{}", msg.partition()),
                                    4 => format!("{}", msg.offset()),
                                    _ => String::new(),
                                };
                                Value::Text(s)
                            }
                            LType::Int => match i {
                                3 => Value::Int(msg.partition() as i64),
                                4 => Value::Int(msg.offset() as i64),
                                _ => Value::Null,
                            },
                            LType::Timestamp => match i {
                                2 => {
                                    let ts = msg.timestamp().to_millis().unwrap_or(0);
                                    Value::Timestamp(ts * 1_000_000)
                                }
                                _ => Value::Null,
                            },
                            _ => Value::Null,
                        };
                        builder.push_cell(i, v);
                    }
                    count += 1;
                    if let Some(n) = limit {
                        if count >= n { break; }
                    }
                }
                None => break,
            }
        }

        builder.finish()
    }
}

impl Connector for KafkaConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        Ok(vec![self.topic.clone()])
    }

    fn scan(&self, table: &str) -> Result<RecordBatch> {
        let cols = vec![
            ("key".to_string(), LType::Text),
            ("value".to_string(), LType::Text),
            ("timestamp".to_string(), LType::Timestamp),
            ("partition".to_string(), LType::Int),
            ("offset".to_string(), LType::Int),
        ];
        let _ = table;
        self.scan_cols(table, &cols, &[], None)
    }

    fn schema(&self, table: &str) -> Result<SchemaRef> {
        let cols = vec![
            ("key".to_string(), LType::Text),
            ("value".to_string(), LType::Text),
            ("timestamp".to_string(), LType::Timestamp),
            ("partition".to_string(), LType::Int),
            ("offset".to_string(), LType::Int),
        ];
        let _ = table;
        Ok(self.scan_cols(table, &cols, &[], Some(0))?.schema())
    }

    fn execute(&self, sql: &str) -> Result<u64> {
        let producer = self.producer()?;
        producer.send_copy(
            &self.topic,
            None,
            Some(sql.as_bytes()),
            None as Option<&[u8]>,
            (),
            None,
        ).context("producing kafka message")?;
        drop(producer);
        Ok(1)
    }

    fn scan_opts(
        &self,
        table: &str,
        projection: Option<&[String]>,
        filters: &[String],
        limit: Option<usize>,
    ) -> Result<RecordBatch> {
        let cols = match projection {
            Some(p) => {
                let all = vec![
                    ("key".to_string(), LType::Text),
                    ("value".to_string(), LType::Text),
                    ("timestamp".to_string(), LType::Timestamp),
                    ("partition".to_string(), LType::Int),
                    ("offset".to_string(), LType::Int),
                ];
                let picked: Vec<_> = p.iter().filter_map(|n| all.iter().find(|(cn,_)| cn == n).cloned()).collect();
                if picked.is_empty() { all } else { picked }
            }
            None => vec![
                ("key".to_string(), LType::Text),
                ("value".to_string(), LType::Text),
                ("timestamp".to_string(), LType::Timestamp),
                ("partition".to_string(), LType::Int),
                ("offset".to_string(), LType::Int),
            ],
        };
        self.scan_cols(table, &cols, filters, limit)
    }

    fn scan_batches(
        &self,
        table: &str,
        projection: Option<&[String]>,
        filters: &[String],
        limit: Option<usize>,
    ) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>> {
        const BATCH: usize = 8192;
        let cols = match projection {
            Some(p) => {
                let all = vec![
                    ("key".to_string(), LType::Text),
                    ("value".to_string(), LType::Text),
                    ("timestamp".to_string(), LType::Timestamp),
                    ("partition".to_string(), LType::Int),
                    ("offset".to_string(), LType::Int),
                ];
                let picked: Vec<_> = p.iter().filter_map(|n| all.iter().find(|(cn,_)| cn == n).cloned()).collect();
                if picked.is_empty() { all } else { picked }
            }
            None => vec![
                ("key".to_string(), LType::Text),
                ("value".to_string(), LType::Text),
                ("timestamp".to_string(), LType::Timestamp),
                ("partition".to_string(), LType::Int),
                ("offset".to_string(), LType::Int),
            ],
        };
        let brokers = self.brokers.clone();
        let topic = self.topic.clone();
        let group_id = self.group_id.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<RecordBatch>>(4);
        std::thread::spawn(move || {
            let run = || -> Result<()> {
                let consumer: KafkaConsumer = ClientConfig::new()
                    .set("bootstrap.servers", &brokers)
                    .set("group.id", &group_id)
                    .set("enable.auto.commit", "false")
                    .set("session.timeout.ms", "6000")
                    .create()?;
                consumer.subscribe(&[&topic])?;
                let mut tb = TableBuilder::new(&cols);
                let mut n = 0usize;
                loop {
                    match consumer.poll(2000) {
                        Some(Ok(msg)) => {
                            for i in 0..cols.len() {
                                let v = match cols[i].1 {
                                    LType::Text => {
                                        let s = match i {
                                            0 => msg.key().map(|k| String::from_utf8_lossy(k).to_string()).unwrap_or_default(),
                                            1 => String::from_utf8_lossy(msg.payload().unwrap_or(&[])).to_string(),
                                            2 => msg.timestamp().to_millis().map(|m| m.to_string()).unwrap_or_default(),
                                            3 => format!("{}", msg.partition()),
                                            4 => format!("{}", msg.offset()),
                                            _ => String::new(),
                                        };
                                        Value::Text(s)
                                    }
                                    LType::Int => match i {
                                        3 => Value::Int(msg.partition() as i64),
                                        4 => Value::Int(msg.offset() as i64),
                                        _ => Value::Null,
                                    },
                                    LType::Timestamp => match i {
                                        2 => { let ts = msg.timestamp().to_millis().unwrap_or(0); Value::Timestamp(ts * 1_000_000) }
                                        _ => Value::Null,
                                    },
                                    _ => Value::Null,
                                };
                                tb.push_cell(i, v);
                            }
                            n += 1;
                            if n >= BATCH {
                                let full = std::mem::replace(&mut tb, TableBuilder::new(&cols));
                                if tx.send(full.finish()).is_err() { return Ok(()); }
                                n = 0;
                            }
                        }
                        None => break,
                        _ => continue,
                    }
                }
                let _ = tx.send(tb.finish());
                Ok(())
            };
            if let Err(e) = run() {
                let _ = tx.send(Err(e));
            }
        });
        Ok(Box::new(rx.into_iter()))
    }
}

fn parse_kv_conninfo(conninfo: &str) -> Result<std::collections::HashMap<String, String>> {
    let mut m = std::collections::HashMap::new();
    for kv in conninfo.split(',') {
        let kv = kv.trim();
        if kv.is_empty() { continue; }
        let (k, v) = kv.split_once('=')
            .ok_or_else(|| anyhow::anyhow!("invalid kafka conninfo entry: {kv}"))?;
        m.insert(k.trim().to_string(), v.trim().to_string());
    }
    Ok(m)
}
