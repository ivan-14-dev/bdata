//! Built-in Elasticsearch connector.
//!
//! An index is a table; the fields of each hit's `_source` are columns,
//! with the type inferred from the first non-null value. Uses the ES
//! REST API over plain HTTP (`reqwest`).
//!
//! NOTE: not exercised in this repo's automated tests (no Elasticsearch
//! server in CI); it compiles against the `reqwest`/`serde_json` APIs. A
//! `match_all` query caps at 10 000 hits — swap for the scroll/PIT API
//! for larger indices.

use std::collections::BTreeSet;

use anyhow::{anyhow, Context, Result};
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::Value as Json;

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value};

pub struct ElasticConnector {
    name: String,
    base: String,
}

impl ElasticConnector {
    /// `base` is the cluster URL, e.g. `http://localhost:9200`.
    pub fn new(base: &str) -> Self {
        Self { name: "elasticsearch".into(), base: base.trim_end_matches('/').to_string() }
    }
}

fn json_value(j: &Json) -> Value {
    match j {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Bool(*b),
        Json::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int(i)
            } else if let Some(f) = n.as_f64() {
                Value::Float(f)
            } else {
                Value::Null
            }
        }
        Json::String(s) => Value::Text(s.clone()),
        other => Value::Text(other.to_string()),
    }
}

fn json_ltype(j: &Json) -> LType {
    match j {
        Json::Bool(_) => LType::Bool,
        Json::Number(n) => if n.is_i64() { LType::Int } else { LType::Float },
        Json::String(_) => LType::Text,
        _ => LType::Text,
    }
}

impl Connector for ElasticConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let url = format!("{}/_cat/indices?format=json", self.base);
        let client = reqwest::blocking::Client::new();
        let body: Vec<Json> = client.get(&url).send().context("GET _cat/indices")?
            .json().context("parsing _cat/indices response")?;
        let mut names = Vec::new();
        for it in &body {
            if let Some(idx) = it.get("index").and_then(|v| v.as_str()) {
                names.push(idx.to_string());
            }
        }
        names.sort();
        Ok(names)
    }

    fn scan(&self, table: &str) -> Result<RecordBatch> {
        self.scan_opts(table, None, &[], None)
    }

    /// Only `limit` is pushed to Elasticsearch (`size`, capped at 10 000);
    /// projection and filters are left to DataFusion, which re-applies
    /// them, so correctness never depends on this. Filter pushdown would
    /// need a SQL-fragment → ES query-DSL translator (roadmap).
    fn scan_opts(
        &self,
        table: &str,
        _projection: Option<&[String]>,
        _filters: &[String],
        limit: Option<usize>,
    ) -> Result<RecordBatch> {
        let size = limit.map(|n| n.min(10_000)).unwrap_or(10_000);
        let url = format!("{}/{}/_search", self.base, table);
        let client = reqwest::blocking::Client::new();
        let body: Json = client.post(&url)
            .json(&serde_json::json!({"size": size, "query": {"match_all": {}}}))
            .send().context(format!("POST /{table}/_search"))?
            .json().context("parsing _search response")?;

        let hits = body
            .get("hits")
            .and_then(|h| h.get("hits"))
            .and_then(|h| h.as_array())
            .ok_or_else(|| anyhow!("unexpected Elasticsearch response for index {table:?}"))?;

        let sources: Vec<&Json> = hits.iter().filter_map(|h| h.get("_source")).collect();

        let mut field_set = BTreeSet::new();
        for src in &sources {
            if let Some(obj) = src.as_object() {
                for k in obj.keys() {
                    field_set.insert(k.clone());
                }
            }
        }
        let cols: Vec<String> = field_set.into_iter().collect();

        let mut types = vec![LType::Text; cols.len()];
        for (i, c) in cols.iter().enumerate() {
            for src in &sources {
                if let Some(v) = src.get(c) {
                    if !v.is_null() {
                        types[i] = json_ltype(v);
                        break;
                    }
                }
            }
        }

        let schema: Vec<(String, LType)> =
            cols.iter().cloned().zip(types.iter().cloned()).collect();
        let mut builder = TableBuilder::new(&schema);
        for src in &sources {
            for (i, c) in cols.iter().enumerate() {
                let v = src.get(c).map(json_value).unwrap_or(Value::Null);
                builder.push_cell(i, v);
            }
        }
        builder.finish()
    }
}
