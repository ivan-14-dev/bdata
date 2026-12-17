//! Built-in Redis connector.
//!
//! Redis has no tables, so BDATA models one as a set of HASH keys
//! sharing a `name:*` prefix: each matching key is a row, its hash
//! fields are columns, and an `id` column holds the suffix after the
//! prefix. All values are read as text (Utf8).

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use anyhow::Result;
use datafusion::arrow::array::{ArrayRef, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;

use super::Connector;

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
}

impl Connector for RedisConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let mut con = self.conn()?;
        // KEYS is O(n); fine for a scaffold, prefer SCAN in production.
        let keys: Vec<String> = redis::cmd("KEYS").arg("*").query(&mut con)?;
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
        let keys: Vec<String> = redis::cmd("KEYS").arg(&pattern).query(&mut con)?;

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
        let mut builders: Vec<StringBuilder> = cols.iter().map(|_| StringBuilder::new()).collect();
        for (id, h) in &rows {
            builders[0].append_value(id);
            for (i, f) in cols.iter().enumerate().skip(1) {
                match h.get(f) {
                    Some(v) => builders[i].append_value(v),
                    None => builders[i].append_null(),
                }
            }
        }

        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(cols.len());
        let mut fields: Vec<Field> = Vec::with_capacity(cols.len());
        for (name, builder) in cols.iter().zip(builders.iter_mut()) {
            arrays.push(Arc::new(builder.finish()));
            fields.push(Field::new(name, DataType::Utf8, true));
        }
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
    }
}
