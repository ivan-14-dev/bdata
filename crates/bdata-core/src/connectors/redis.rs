//! Built-in Redis connector.
//!
//! Redis has no tables, so BDATA models one as a set of HASH keys
//! sharing a `name:*` prefix: each matching key is a row, its hash
//! fields are columns, and an `id` column holds the suffix after the
//! prefix. All values are read as text (Utf8).

use std::collections::{BTreeSet, HashMap};

use anyhow::Result;
use datafusion::arrow::record_batch::RecordBatch;

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value};

pub struct RedisConnector {
    name: String,
    url: String,
}

impl RedisConnector {
    /// `url` is a Redis connection string, e.g. `redis://127.0.0.1:6379`.
    pub fn new(url: &str) -> Self {
        Self { name: "redis".into(), url: url.into() }
    }

    fn conn(&self) -> Result<redis::Connection> {
        Ok(redis::Client::open(self.url.as_str())?.get_connection()?)
    }

    /// Collect keys matching a pattern with a cursor-based SCAN (does not
    /// block the server, unlike KEYS).
    fn scan_keys(con: &mut redis::Connection, pattern: &str) -> Result<Vec<String>> {
        let mut cursor: u64 = 0;
        let mut keys = Vec::new();
        loop {
            let (next, batch): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(pattern)
                .arg("COUNT")
                .arg(500)
                .query(con)?;
            keys.extend(batch);
            if next == 0 {
                break;
            }
            cursor = next;
        }
        Ok(keys)
    }
}

impl Connector for RedisConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let mut con = self.conn()?;
        let keys = Self::scan_keys(&mut con, "*")?;
        let mut set = BTreeSet::new();
        for k in keys {
            if let Some((prefix, _)) = k.split_once(':') {
                set.insert(prefix.to_string());
            }
        }
        Ok(set.into_iter().collect())
    }

    fn scan(&self, table: &str) -> Result<RecordBatch> {
        let mut con = self.conn()?;
        let pattern = format!("{table}:*");
        let keys = Self::scan_keys(&mut con, &pattern)?;

        let mut fields_set = BTreeSet::new();
        let mut rows: Vec<(String, HashMap<String, String>)> = Vec::new();
        let strip = format!("{table}:");
        for k in &keys {
            let h: HashMap<String, String> = redis::cmd("HGETALL").arg(k).query(&mut con)?;
            for f in h.keys() {
                fields_set.insert(f.clone());
            }
            let id = k.strip_prefix(&strip).unwrap_or(k).to_string();
            rows.push((id, h));
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        let cols: Vec<String> = std::iter::once("id".to_string())
            .chain(fields_set.into_iter())
            .collect();
        let schema: Vec<(String, LType)> = cols.iter().map(|c| (c.clone(), LType::Text)).collect();

        let mut builder = TableBuilder::new(&schema);
        for (id, h) in &rows {
            builder.push_cell(0, Value::Text(id.clone()));
            for (i, f) in cols.iter().enumerate().skip(1) {
                let v = match h.get(f) { Some(x) => Value::Text(x.clone()), None => Value::Null };
                builder.push_cell(i, v);
            }
        }
        builder.finish()
    }
}
