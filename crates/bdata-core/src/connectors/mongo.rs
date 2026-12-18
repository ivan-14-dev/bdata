//! Built-in MongoDB connector.
//!
//! A collection is a table; top-level document fields are columns, with
//! the column type inferred from the first non-null value seen. Nested
//! documents/arrays and other BSON types fall back to their text form.
//!
//! NOTE: not exercised in this repo's automated tests (no MongoDB server
//! in CI); it compiles against the `mongodb` sync API. The sync client
//! drives its own runtime, so the engine runs connector scans on a
//! blocking thread (see `provider.rs`).

use std::collections::BTreeSet;

use anyhow::Result;
use datafusion::arrow::record_batch::RecordBatch;
use mongodb::bson::{doc, Bson, Document};
use mongodb::sync::Client;

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value};

pub struct MongoConnector {
    name: String,
    uri: String,
    db: String,
}

impl MongoConnector {
    /// `uri` is a MongoDB connection string, `db` the database name.
    pub fn new(uri: &str, db: &str) -> Self {
        Self { name: "mongodb".into(), uri: uri.into(), db: db.into() }
    }

    fn client(&self) -> Result<Client> {
        Ok(Client::with_uri_str(&self.uri)?)
    }
}

fn bson_value(b: &Bson) -> Value {
    match b {
        Bson::Int32(x) => Value::Int(*x as i64),
        Bson::Int64(x) => Value::Int(*x),
        Bson::Double(x) => Value::Float(*x),
        Bson::Boolean(x) => Value::Bool(*x),
        Bson::String(s) => Value::Text(s.clone()),
        Bson::Null => Value::Null,
        other => Value::Text(other.to_string()),
    }
}

fn bson_ltype(b: &Bson) -> LType {
    match b {
        Bson::Int32(_) | Bson::Int64(_) => LType::Int,
        Bson::Double(_) => LType::Float,
        Bson::Boolean(_) => LType::Bool,
        _ => LType::Text,
    }
}

impl Connector for MongoConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let client = self.client()?;
        let mut names = client.database(&self.db).list_collection_names().run()?;
        names.sort();
        Ok(names)
    }

    fn scan(&self, table: &str) -> Result<RecordBatch> {
        self.scan_opts(table, None, &[], None)
    }

    /// Only `limit` is pushed to MongoDB (`.limit(n)`); projection and
    /// filters are left to DataFusion (the engine re-applies them), so
    /// correctness never depends on this. Filter pushdown would need a
    /// SQL-fragment → BSON translator (roadmap).
    fn scan_opts(
        &self,
        table: &str,
        _projection: Option<&[String]>,
        _filters: &[String],
        limit: Option<usize>,
    ) -> Result<RecordBatch> {
        let client = self.client()?;
        let coll = client.database(&self.db).collection::<Document>(table);
        let mut find = coll.find(doc! {});
        if let Some(n) = limit {
            find = find.limit(n as i64);
        }
        let cursor = find.run()?;

        let mut docs: Vec<Document> = Vec::new();
        for d in cursor {
            docs.push(d?);
        }

        // Column set = union of top-level field names, sorted.
        let mut field_set = BTreeSet::new();
        for d in &docs {
            for (k, _) in d.iter() {
                field_set.insert(k.clone());
            }
        }
        let cols: Vec<String> = field_set.into_iter().collect();

        // Infer each column's type from its first non-null value.
        let mut types = vec![LType::Text; cols.len()];
        for (i, c) in cols.iter().enumerate() {
            for d in &docs {
                if let Some(b) = d.get(c) {
                    if !matches!(b, Bson::Null) {
                        types[i] = bson_ltype(b);
                        break;
                    }
                }
            }
        }

        let schema: Vec<(String, LType)> =
            cols.iter().cloned().zip(types.iter().cloned()).collect();
        let mut builder = TableBuilder::new(&schema);
        for d in &docs {
            for (i, c) in cols.iter().enumerate() {
                let v = d.get(c).map(bson_value).unwrap_or(Value::Null);
                builder.push_cell(i, v);
            }
        }
        builder.finish()
    }
}
