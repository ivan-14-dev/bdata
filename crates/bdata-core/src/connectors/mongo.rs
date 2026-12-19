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
use mongodb::bson::{Bson, Document};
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
        Bson::Array(items) => Value::List(
            items.iter().map(|e| match e {
                Bson::String(s) => s.clone(),
                other => other.to_string(),
            }).collect(),
        ),
        Bson::Null => Value::Null,
        other => Value::Text(other.to_string()),
    }
}

fn bson_ltype(b: &Bson) -> LType {
    match b {
        Bson::Int32(_) | Bson::Int64(_) => LType::Int,
        Bson::Double(_) => LType::Float,
        Bson::Boolean(_) => LType::Bool,
        Bson::Array(_) => LType::List,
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

    /// Pushes `limit` (`.limit(n)`) and exact equality predicates into
    /// MongoDB; projection and non-equality predicates are left to
    /// DataFusion. Filters are Inexact (re-applied by the engine), so
    /// pushdown is purely an optimization and can never drop a matching row.
    fn scan_opts(
        &self,
        table: &str,
        _projection: Option<&[String]>,
        filters: &[String],
        limit: Option<usize>,
    ) -> Result<RecordBatch> {
        let client = self.client()?;
        let coll = client.database(&self.db).collection::<Document>(table);
        // Push only exact equality predicates (`"col" = <literal>`). Anything
        // else is left to DataFusion, which re-applies every filter (they are
        // reported Inexact), so a pushed filter can only ever return a superset
        // — never dropping a matching row.
        let mut query = Document::new();
        for f in filters {
            if let Some((col, val)) = parse_equality(f) {
                if !query.contains_key(&col) {
                    query.insert(col, val);
                }
            }
        }
        let mut find = coll.find(query);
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

/// Parse a SQL equality fragment of the exact shape produced by the
/// provider's `expr_to_sql` — `("col" = <literal>)` — into a BSON field
/// filter. Returns None for anything that is not a plain equality on a
/// quoted column against a string or numeric literal, so only predicates
/// that translate exactly are ever pushed.
fn parse_equality(fragment: &str) -> Option<(String, Bson)> {
    let s = fragment.trim();
    let inner = s.strip_prefix('(')?.strip_suffix(')')?;
    let rest = inner.strip_prefix('"')?;
    let close = rest.find('"')?;
    let col = rest[..close].to_string();
    let after = rest[close + 1..].trim_start();
    // equality only: "= " but not ">=", "<=", "<>"
    let lit = after.strip_prefix("= ")?.trim();
    let value = if lit.len() >= 2 && lit.starts_with('\'') && lit.ends_with('\'') {
        Bson::String(lit[1..lit.len() - 1].replace("''", "'"))
    } else if let Ok(i) = lit.parse::<i64>() {
        Bson::Int64(i)
    } else if let Ok(f) = lit.parse::<f64>() {
        Bson::Double(f)
    } else {
        return None;
    };
    Some((col, value))
}

#[cfg(test)]
mod tests {
    use super::parse_equality;
    use mongodb::bson::Bson;

    #[test]
    fn parses_string_and_numeric_equality() {
        assert_eq!(parse_equality("(\"ville\" = 'Douala')"),
                   Some(("ville".to_string(), Bson::String("Douala".into()))));
        assert_eq!(parse_equality("(\"age\" = 25)"),
                   Some(("age".to_string(), Bson::Int64(25))));
    }

    #[test]
    fn rejects_non_equality() {
        assert!(parse_equality("(\"age\" >= 25)").is_none());
        assert!(parse_equality("(\"age\" <> 25)").is_none());
        assert!(parse_equality("(\"a\" = \"b\")").is_none()); // column=column, not a literal
    }
}
