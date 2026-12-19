//! Built-in API REST connector.
//!
//! A `RestConnector` is configured with a base URL, optional auth header and
//! a list of *resources*: each resource is a name + a relative path whose
//! JSON response is an array of objects — every object becomes a row, every
//! key a column. Projection / filter / limit are applied client-side.

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::Value;

use serde::Deserialize;

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value as RowValue};

/// One REST resource exposed as a table.
#[derive(Clone, Debug, Deserialize)]
pub struct RestResource {
    pub name: String,
    pub path: String,
    /// JQ-like path into the response to find the array of rows. Empty = the
    /// response itself must be an array. Each path segment is a key.
    #[serde(default)]
    pub json_path: String,
}

/// A REST source: base URL + resources + optional bearer token.
pub struct RestConnector {
    name: String,
    base_url: String,
    token: Option<String>,
    resources: Vec<RestResource>,
}

impl RestConnector {
    pub fn open(base_url: &str, resources: Vec<RestResource>, token: Option<String>) -> Result<Self> {
        anyhow::ensure!(!base_url.is_empty(), "rest base_url required");
        anyhow::ensure!(!resources.is_empty(), "rest needs at least one resource");
        Ok(Self { name: "rest".to_string(), base_url: base_url.trim_end_matches('/').to_string(), token, resources })
    }

    fn get_json(&self, path: &str) -> Result<Value> {
        let url = format!("{}{}", self.base_url, path);
        let client = reqwest::blocking::Client::new();
        let mut req = client.get(&url);
        if let Some(t) = &self.token {
            req = req.bearer_auth(t);
        }
        let body = req.send().context(format!("GET {url}"))?
            .text().context("reading response body")?;
        serde_json::from_str(&body).context("parsing JSON response")
    }

    /// Resolve a JQ-like path against a JSON value, returning the array node
    /// (or the root if the path is empty).
    fn resolve_array<'a>(&self, root: &'a Value, path: &str) -> Result<&'a [Value]> {
        let mut node = root;
        if !path.is_empty() {
            for seg in path.split('/') {
                if seg.is_empty() { continue; }
                node = match node.get(seg) {
                    Some(n) => n,
                    None => anyhow::bail!("path {path:?}: key {seg:?} not found in response"),
                };
            }
        }
        node.as_array().map(|v| v.as_slice()).context("resolved path is not a JSON array")
    }

    /// Infer columns (name -> LType) from the first row object.
    fn columns_from_rows(rows: &[Value]) -> Result<Vec<(String, LType)>> {
        let first = rows.first().context("empty result set: cannot infer columns")?;
        let obj = first.as_object().context("response items must be JSON objects")?;
        let mut cols = Vec::new();
        for (k, v) in obj {
            cols.push((k.clone(), json_type_to_ltype(v)));
        }
        anyhow::ensure!(!cols.is_empty(), "no columns inferred");
        Ok(cols)
    }

    fn rows_to_batches(&self, cols: &[(String, LType)], rows: &[Value]) -> Result<RecordBatch> {
        let mut builder = TableBuilder::new(cols);
        for row in rows {
            let obj = row.as_object().context("row must be a JSON object")?;
            for (i, (name, _)) in cols.iter().enumerate() {
                let v = obj.get(name).map(|v| json_value_to_row(v)).unwrap_or(RowValue::Null);
                builder.push_cell(i, v);
            }
        }
        builder.finish()
    }
}

fn json_type_to_ltype(v: &Value) -> LType {
    match v {
        Value::Null => LType::Text,
        Value::Bool(_) => LType::Bool,
        Value::Number(n) => { if n.is_i64() || n.is_u64() { LType::Int } else { LType::Float } }
        Value::String(_) => LType::Text,
        Value::Array(_) => LType::List,
        Value::Object(_) => LType::Text,
    }
}

fn json_value_to_row(v: &Value) -> RowValue {
    match v {
        Value::Null => RowValue::Null,
        Value::Bool(b) => RowValue::Bool(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() { RowValue::Int(i) }
            else if let Some(u) = n.as_u64() { RowValue::Int(u as i64) }
            else { RowValue::Float(n.as_f64().unwrap_or(0.0)) }
        }
        Value::String(s) => RowValue::Text(s.clone()),
        Value::Array(items) => RowValue::List(items.iter().map(|i| match i { Value::String(s) => s.clone(), _ => i.to_string() }).collect()),
        Value::Object(_) => RowValue::Text(v.to_string()),
    }
}

impl Connector for RestConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        Ok(self.resources.iter().map(|r| r.name.clone()).collect())
    }

    fn scan(&self, table: &str) -> Result<RecordBatch> {
        let resource = self.resources.iter().find(|r| r.name == table)
            .ok_or_else(|| anyhow::anyhow!("unknown rest resource {table:?}"))?;
        let json = self.get_json(&resource.path)?;
        let rows = self.resolve_array(&json, &resource.json_path)?;
        let cols = Self::columns_from_rows(rows)?;
        self.rows_to_batches(&cols, rows)
    }

    fn schema(&self, table: &str) -> Result<SchemaRef> {
        let resource = self.resources.iter().find(|r| r.name == table)
            .ok_or_else(|| anyhow::anyhow!("unknown rest resource {table:?}"))?;
        let json = self.get_json(&resource.path)?;
        let rows = self.resolve_array(&json, &resource.json_path)?;
        if rows.is_empty() {
            return Ok(std::sync::Arc::new(datafusion::arrow::datatypes::Schema::empty()));
        }
        let cols = Self::columns_from_rows(rows)?;
        let batch = TableBuilder::new(&cols).finish()?;
        Ok(batch.schema())
    }

    fn execute(&self, _sql: &str) -> Result<u64> {
        anyhow::bail!("rest connector is read-only")
    }
}
