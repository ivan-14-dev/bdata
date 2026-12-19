//! Built-in DuckDB connector (embedded, zero-setup), with projection /
//! filter / limit pushdown into DuckDB SQL.
//!
//! Row building goes through the shared [`crate::rowset`] module, like the
//! SQLite connector. Cells are read as text and coerced by [`ColBuilder`],
//! so this works with any DuckDB column type.

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use duckdb::Connection;

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value};

fn ltype(decl: &str) -> LType {
    let d = decl.to_uppercase();
    if d.contains("INT") && !d.contains("DECIMAL") && !d.contains("NUMERIC") {
        LType::Int
    } else if d.contains("FLOAT") || d.contains("DOUBLE") || d.contains("REAL") {
        LType::Float
    } else if d.contains("DECIMAL") || d.contains("NUMERIC") {
        LType::Decimal(crate::rowset::DECIMAL_SCALE)
    } else if d.contains("BOOLEAN") || d.contains("BOOL") {
        LType::Bool
    } else if d.contains("DATE") {
        LType::Date
    } else if d.contains("TIMESTAMP") {
        LType::Timestamp
    } else if d.contains("TIME") {
        LType::Time
    } else if d.contains("BLOB") || d.contains("BINARY") || d.contains("BYTEA") {
        LType::Binary
    } else if d.contains("JSON") || d.contains("UUID") {
        LType::Text
    } else {
        LType::Text
    }
}

/// Read one DuckDB cell as text (coerced by TableBuilder).
fn cell_from_duckdb(row: &duckdb::Row, i: usize) -> Result<Value> {
    match row.get::<_, Option<String>>(i) {
        Ok(Some(s)) => Ok(Value::Text(s)),
        Ok(None) => Ok(Value::Null),
        Err(_) => Ok(Value::Null),
    }
}

pub struct DuckDBConnector {
    name: String,
    path: String,
}

impl DuckDBConnector {
    pub fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("opening {path}"))?;
        conn.execute_batch("SELECT 1;").context("probing duckdb")?;
        Ok(Self { name: "duckdb".to_string(), path: path.to_string() })
    }

    fn conn(&self) -> Result<Connection> {
        Ok(Connection::open(&self.path)?)
    }

    fn columns(&self, table: &str) -> Result<Vec<(String, LType)>> {
        let conn = self.conn()?;
        let sql = format!("DESCRIBE \"{table}\"");
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map([], |r| {
            let name: String = r.get(0)?;
            let decl: String = r.get::<_, Option<String>>(1)?.unwrap_or_default();
            Ok((name, ltype(&decl)))
        })?;
        let mut cols = Vec::new();
        for r in rows {
            cols.push(r?);
        }
        anyhow::ensure!(!cols.is_empty(), "table {table:?} not found or has no columns");
        Ok(cols)
    }

    fn resolve_cols(&self, table: &str, projection: Option<&[String]>) -> Result<Vec<(String, LType)>> {
        let all = self.columns(table)?;
        Ok(match projection {
            Some(p) => {
                let picked: Vec<_> = p
                    .iter()
                    .filter_map(|n| all.iter().find(|(cn, _)| cn == n).cloned())
                    .collect();
                if picked.is_empty() { all } else { picked }
            }
            None => all,
        })
    }

    fn scan_cols(
        &self,
        table: &str,
        cols: &[(String, LType)],
        filters: &[String],
        limit: Option<usize>,
    ) -> Result<RecordBatch> {
        let conn = self.conn()?;
        let sel = cols.iter().map(|(c, _)| format!("\"{c}\"")).collect::<Vec<_>>().join(", ");
        let mut sql = format!("SELECT {sel} FROM \"{table}\"");
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" LIMIT {n}");
        }

        let mut builder = TableBuilder::new(cols);
        let ncol = cols.len();
        let mut stmt = conn.prepare(&sql)?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            for i in 0..ncol {
                let v = cell_from_duckdb(&row, i)?;
                builder.push_cell(i, v);
            }
        }
        builder.finish()
    }
}

impl Connector for DuckDBConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let conn = self.conn()?;
        let mut stmt = conn.prepare("SHOW TABLES")?;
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
        let cols = self.resolve_cols(table, projection)?;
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
        let cols = self.resolve_cols(table, projection)?;
        let sel = cols.iter().map(|(c, _)| format!("\"{c}\"")).collect::<Vec<_>>().join(", ");
        let mut sql = format!("SELECT {sel} FROM \"{table}\"");
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" LIMIT {n}");
        }
        let path = self.path.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<RecordBatch>>(4);
        std::thread::spawn(move || {
            let run = || -> Result<()> {
                let conn = Connection::open(&path)?;
                let mut stmt = conn.prepare(&sql)?;
                let mut rows = stmt.query([])?;
                let mut tb = TableBuilder::new(&cols);
                let mut n = 0usize;
                while let Some(row) = rows.next()? {
                    for i in 0..cols.len() {
                        let v = cell_from_duckdb(&row, i)?;
                        tb.push_cell(i, v);
                    }
                    n += 1;
                    if n >= BATCH {
                        let full = std::mem::replace(&mut tb, TableBuilder::new(&cols));
                        if tx.send(full.finish()).is_err() {
                            return Ok(());
                        }
                        n = 0;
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
