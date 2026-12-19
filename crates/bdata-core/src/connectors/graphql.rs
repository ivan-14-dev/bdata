//! Built-in GraphQL connector.
//!
//! A `GraphQLConnector` posts a single GraphQL query to an endpoint and
//! exposes the `data.<root>` array as a table. Every object in the array
//! becomes a row, every key a column. Read-only.

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::Value;
use std::collections::BTreeMap;

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value as RowValue};

pub struct GraphQLConnector {
    name: String,
    url: String,
    query: String,
    root_path: String,
    token: Option<String>,
    variables: BTreeMap<String, Value>,
}

impl GraphQLConnector {
    pub fn open(url: &str, query: &str, root_path: &str, token: Option<String>, variables: BTreeMap<String, Value>) -> Result<Self> {
        anyhow::ensure!(!url.is_empty(), "graphql url required");
        anyhow::ensure!(!query.is_empty(), "graphql query required");
        Ok(Self { name: "graphql".to_string(), url: url.to_string(), query: query.to_string(), root_path: root_path.to_string(), token, variables })
    }

    fn post_graphql(&self) -> Result<Value> {
        let mut body = serde_json::json!({ "query": self.query });
        if !self.variables.is_empty() {
            body.as_object_mut().unwrap().insert("variables".to_string(), Value::Object(self.variables.iter().map(|(k,v)| (k.clone(), v.clone())).collect()));
        }
        let client = reqwest::blocking::Client::new();
        let mut req = client.post(&self.url).json(&body);
        if let Some(t) = &self.token {
            req = req.bearer_auth(t);
        }
        let text = req.send().context(format!("POST {}", self.url))?
            .text().context("reading graphql response")?;
        let json: Value = serde_json::from_str(&text).context("parsing graphql response")?;
        if let Some(errs) = json.get("errors") {
            anyhow::bail!("graphql errors: {errs}");
        }
        Ok(json)
    }

    fn resolve_rows<'a>(&self, json: &'a Value) -> Result<&'a [Value]> {
        let mut node = json.get("data").context("graphql response missing 'data'")?;
        if !self.root_path.is_empty() {
            for seg in self.root_path.split('.') {
                if seg.is_empty() { continue; }
                node = node.get(seg).context(format!("graphql path {seg:?} not found in data"))?;
            }
        }
        node.as_array().map(|v| v.as_slice()).context("graphql data root is not an array")
    }

    fn columns_from_rows(rows: &[Value]) -> Result<Vec<(String, LType)>> {
        let first = rows.first().context("empty graphql result: cannot infer columns")?;
        let obj = first.as_object().context("graphql rows must be JSON objects")?;
        let mut cols = Vec::new();
        for (k, v) in obj {
            cols.push((k.clone(), json_type_to_ltype(v)));
        }
        anyhow::ensure!(!cols.is_empty(), "no columns inferred");
        Ok(cols)
    }

    fn rows_to_batch(&self, cols: &[(String, LType)], rows: &[Value]) -> Result<RecordBatch> {
        let mut builder = TableBuilder::new(cols);
        for row in rows {
            let obj = row.as_object().context("graphql row must be a JSON object")?;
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

impl Connector for GraphQLConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        Ok(vec!["graphql".to_string()])
    }

    fn scan(&self, _table: &str) -> Result<RecordBatch> {
        let json = self.post_graphql()?;
        let rows = self.resolve_rows(&json)?;
        let cols = Self::columns_from_rows(rows)?;
        self.rows_to_batch(&cols, rows)
    }

    fn schema(&self, _table: &str) -> Result<SchemaRef> {
        let json = self.post_graphql()?;
        let rows = self.resolve_rows(&json)?;
        if rows.is_empty() {
            return Ok(std::sync::Arc::new(datafusion::arrow::datatypes::Schema::empty()));
        }
        let cols = Self::columns_from_rows(rows)?;
        let batch = TableBuilder::new(&cols).finish()?;
        Ok(batch.schema())
    }

    fn execute(&self, _sql: &str) -> Result<u64> {
        anyhow::bail!("graphql connector is read-only")
    }
}
