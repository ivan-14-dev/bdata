//! Built-in SQLite connector (reference implementation).

use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::{ArrayRef, Float64Builder, Int64Builder, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use rusqlite::types::Value;
use rusqlite::Connection;

use super::Connector;

#[derive(Clone, Copy)]
enum ColKind {
    Int,
    Float,
    Text,
}

fn classify(decl: &str) -> ColKind {
    let d = decl.to_uppercase();
    if d.contains("INT") {
        ColKind::Int
    } else if d.contains("REAL") || d.contains("FLOA") || d.contains("DOUB") || d.contains("NUM") || d.contains("DEC") {
        ColKind::Float
    } else {
        ColKind::Text
    }
}

pub struct SqliteConnector {
    name: String,
    path: String,
}

impl SqliteConnector {
    /// Open (and validate) an SQLite database file.
    pub fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("opening {path}"))?;
        conn.execute_batch("SELECT 1;").context("probing database")?;
        Ok(Self {
            name: "sqlite".to_string(),
            path: path.to_string(),
        })
    }

    fn conn(&self) -> Result<Connection> {
        Ok(Connection::open(&self.path)?)
    }
}

enum B {
    I(Int64Builder),
    F(Float64Builder),
    S(StringBuilder),
}

impl Connector for SqliteConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare(
            "SELECT name FROM sqlite_master WHERE type='table' \
             AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    fn scan(&self, table: &str) -> Result<RecordBatch> {
        let conn = self.conn()?;

        // Columns and their declared types.
        let mut info = conn.prepare(&format!("PRAGMA table_info(\"{table}\")"))?;
        let cols: Vec<(String, ColKind)> = info
            .query_map([], |r| {
                let name: String = r.get(1)?;
                let decl: String = r.get::<_, Option<String>>(2)?.unwrap_or_default();
                Ok((name, classify(&decl)))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        anyhow::ensure!(!cols.is_empty(), "table {table:?} not found or has no columns");

        let ncol = cols.len();
        let select = format!(
            "SELECT {} FROM \"{}\"",
            cols.iter()
                .map(|(c, _)| format!("\"{c}\""))
                .collect::<Vec<_>>()
                .join(", "),
            table
        );
        let mut stmt = conn.prepare(&select)?;

        let mut builders: Vec<B> = cols
            .iter()
            .map(|(_, k)| match k {
                ColKind::Int => B::I(Int64Builder::new()),
                ColKind::Float => B::F(Float64Builder::new()),
                ColKind::Text => B::S(StringBuilder::new()),
            })
            .collect();

        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            for (i, builder) in builders.iter_mut().enumerate() {
                let v: Value = row.get(i)?;
                match builder {
                    B::I(b) => match v {
                        Value::Integer(x) => b.append_value(x),
                        Value::Real(x) => b.append_value(x as i64),
                        Value::Text(s) => match s.parse::<i64>() {
                            Ok(x) => b.append_value(x),
                            Err(_) => b.append_null(),
                        },
                        _ => b.append_null(),
                    },
                    B::F(b) => match v {
                        Value::Real(x) => b.append_value(x),
                        Value::Integer(x) => b.append_value(x as f64),
                        Value::Text(s) => match s.parse::<f64>() {
                            Ok(x) => b.append_value(x),
                            Err(_) => b.append_null(),
                        },
                        _ => b.append_null(),
                    },
                    B::S(b) => match v {
                        Value::Text(s) => b.append_value(s),
                        Value::Integer(x) => b.append_value(x.to_string()),
                        Value::Real(x) => b.append_value(x.to_string()),
                        _ => b.append_null(),
                    },
                }
            }
        }

        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(ncol);
        let mut fields: Vec<Field> = Vec::with_capacity(ncol);
        for ((name, _), builder) in cols.iter().zip(builders.iter_mut()) {
            let (arr, dt): (ArrayRef, DataType) = match builder {
                B::I(b) => (Arc::new(b.finish()), DataType::Int64),
                B::F(b) => (Arc::new(b.finish()), DataType::Float64),
                B::S(b) => (Arc::new(b.finish()), DataType::Utf8),
            };
            arrays.push(arr);
            fields.push(Field::new(name, dt, true));
        }

        let schema = Arc::new(Schema::new(fields));
        Ok(RecordBatch::try_new(schema, arrays)?)
    }
}
