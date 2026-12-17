//! Built-in SQLite connector (reference implementation), with
//! projection / filter / limit pushdown into SQLite SQL.

use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::{ArrayRef, Float64Builder, Int64Builder, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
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
    pub fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("opening {path}"))?;
        conn.execute_batch("SELECT 1;").context("probing database")?;
        Ok(Self { name: "sqlite".to_string(), path: path.to_string() })
    }

    fn conn(&self) -> Result<Connection> {
        Ok(Connection::open(&self.path)?)
    }

    fn columns(&self, table: &str) -> Result<Vec<(String, ColKind)>> {
        let conn = self.conn()?;
        let mut info = conn.prepare(&format!("PRAGMA table_info(\"{table}\")"))?;
        let cols = info
            .query_map([], |r| {
                let name: String = r.get(1)?;
                let decl: String = r.get::<_, Option<String>>(2)?.unwrap_or_default();
                Ok((name, classify(&decl)))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        anyhow::ensure!(!cols.is_empty(), "table {table:?} not found or has no columns");
        Ok(cols)
    }

    fn scan_cols(
        &self,
        table: &str,
        cols: &[(String, ColKind)],
        filters: &[String],
        limit: Option<usize>,
    ) -> Result<RecordBatch> {
        let conn = self.conn()?;
        let sel = cols
            .iter()
            .map(|(c, _)| format!("\"{c}\""))
            .collect::<Vec<_>>()
            .join(", ");
        let mut sql = format!("SELECT {sel} FROM \"{table}\"");
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" LIMIT {n}");
        }

        let mut stmt = conn.prepare(&sql)?;
        enum B {
            I(Int64Builder),
            F(Float64Builder),
            S(StringBuilder),
        }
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
                        Value::Text(s) => match s.parse::<i64>() { Ok(x) => b.append_value(x), Err(_) => b.append_null() },
                        _ => b.append_null(),
                    },
                    B::F(b) => match v {
                        Value::Real(x) => b.append_value(x),
                        Value::Integer(x) => b.append_value(x as f64),
                        Value::Text(s) => match s.parse::<f64>() { Ok(x) => b.append_value(x), Err(_) => b.append_null() },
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

        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(cols.len());
        let mut fields: Vec<Field> = Vec::with_capacity(cols.len());
        for ((name, _), builder) in cols.iter().zip(builders.iter_mut()) {
            let (arr, dt): (ArrayRef, DataType) = match builder {
                B::I(b) => (Arc::new(b.finish()), DataType::Int64),
                B::F(b) => (Arc::new(b.finish()), DataType::Float64),
                B::S(b) => (Arc::new(b.finish()), DataType::Utf8),
            };
            arrays.push(arr);
            fields.push(Field::new(name, dt, true));
        }
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
    }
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
        let cols = self.columns(table)?;
        self.scan_cols(table, &cols, &[], None)
    }

    fn schema(&self, table: &str) -> Result<SchemaRef> {
        let cols = self.columns(table)?;
        Ok(self.scan_cols(table, &cols, &[], Some(0))?.schema())
    }

    fn execute(&self, sql: &str) -> Result<u64> {
        let conn = self.conn()?;
        Ok(conn.execute(sql, [])? as u64)
    }

    fn scan_opts(
        &self,
        table: &str,
        projection: Option<&[String]>,
        filters: &[String],
        limit: Option<usize>,
    ) -> Result<RecordBatch> {
        let all = self.columns(table)?;
        let cols: Vec<(String, ColKind)> = match projection {
            Some(p) => {
                let picked: Vec<_> = p
                    .iter()
                    .filter_map(|n| all.iter().find(|(cn, _)| cn == n).cloned())
                    .collect();
                if picked.is_empty() { all } else { picked }
            }
            None => all,
        };
        self.scan_cols(table, &cols, filters, limit)
    }
}
