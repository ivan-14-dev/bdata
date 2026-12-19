//! Built-in MySQL / MariaDB connector, with projection / filter / limit
//! pushdown into MySQL SQL.
//!
//! Row building goes through the shared [`crate::rowset`] module. Cells are
//! read as text and coerced by [`ColBuilder`].

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use mysql::{Conn, Opts};
use mysql::prelude::Queryable;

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
    } else if d.contains("BOOL") || d.contains("BOOLEAN") {
        LType::Bool
    } else if d.contains("DATE") {
        LType::Date
    } else if d.contains("TIMESTAMP") || d.contains("DATETIME") {
        LType::Timestamp
    } else if d.contains("TIME") {
        LType::Time
    } else if d.contains("BLOB") || d.contains("BINARY") || d.contains("BYTEA") {
        LType::Binary
    } else if d.contains("JSON") {
        LType::Text
    } else {
        LType::Text
    }
}

/// Read one MySQL cell as text (coerced by TableBuilder).
fn mysql_cell(row: &mysql::Row, i: usize) -> Result<Value> {
    match row.get_opt::<String, _>(i) {
        Some(Ok(s)) => Ok(Value::Text(s)),
        _ => Ok(Value::Null),
    }
}

/// Read an optional string column from a MySQL row.
fn opt_str(row: &mysql::Row, i: usize) -> Option<String> {
    match row.get_opt::<String, _>(i) {
        Some(Ok(s)) => Some(s),
        _ => None,
    }
}

pub struct MysqlConnector {
    name: String,
    conninfo: String,
}

impl MysqlConnector {
    pub fn open(conninfo: &str) -> Result<Self> {
        let opts = Opts::from_url(conninfo)
            .with_context(|| format!("parsing mysql url {conninfo}"))?;
        let mut conn = Conn::new(opts).with_context(|| format!("opening mysql {conninfo}"))?;
        conn.query_iter("SELECT 1").context("probing mysql")?;
        Ok(Self { name: "mysql".to_string(), conninfo: conninfo.to_string() })
    }

    fn conn(&self) -> Result<Conn> {
        let opts = Opts::from_url(&self.conninfo)
            .with_context(|| format!("parsing mysql url {}", self.conninfo))?;
        Ok(Conn::new(opts)?)
    }

    fn columns(&self, table: &str) -> Result<Vec<(String, LType)>> {
        let mut conn = self.conn()?;
        let mut cols = Vec::new();
        let sql = format!("DESCRIBE `{table}`");
        let mut result = conn.query_iter(sql)?;
        for row in result {
            let row = row.context("reading column row")?;
            let name = opt_str(&row, 0usize).unwrap_or_default();
            let decl = opt_str(&row, 1usize).unwrap_or_default();
            anyhow::ensure!(!name.is_empty(), "empty column name in DESCRIBE {table}");
            cols.push((name, ltype(&decl)));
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
        let mut conn = self.conn()?;
        let sel = cols.iter().map(|(c, _)| format!("`{c}`")).collect::<Vec<_>>().join(", ");
        let mut sql = format!("SELECT {sel} FROM `{table}`");
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" LIMIT {n}");
        }

        let mut builder = TableBuilder::new(cols);
        let ncol = cols.len();
        let result = conn.query_iter(sql)?;
        for row in result {
            let row = row.context("reading data row")?;
            for i in 0..ncol {
                builder.push_cell(i, mysql_cell(&row, i)?);
            }
        }
        builder.finish()
    }
}

impl Connector for MysqlConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let mut conn = self.conn()?;
        let mut out = Vec::new();
        let mut result = conn.query_iter("SHOW TABLES")?;
        for row in result {
            let row = row.context("reading table row")?;
            let name = opt_str(&row, 0usize).unwrap_or_default();
            if !name.is_empty() {
                out.push(name);
            }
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
        let mut conn = self.conn()?;
        let _ = conn.query_iter(sql).context("executing write")?;
        Ok(0)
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
        let sel = cols.iter().map(|(c, _)| format!("`{c}`")).collect::<Vec<_>>().join(", ");
        let mut sql = format!("SELECT {sel} FROM `{table}`");
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" LIMIT {n}");
        }
        let conninfo = self.conninfo.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<RecordBatch>>(4);
        std::thread::spawn(move || {
            let run = || -> Result<()> {
                let opts = Opts::from_url(&conninfo).context("parsing mysql url")?;
                let mut conn = Conn::new(opts)?;
                let mut result = conn.query_iter(sql)?;
                let mut tb = TableBuilder::new(&cols);
                let mut n = 0usize;
                while let Some(row) = result.next() {
                    let row = row.context("reading data row")?;
                    for i in 0..cols.len() {
                        tb.push_cell(i, mysql_cell(&row, i)?);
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
