//! Built-in Oracle connector (`oracle` / rust-oracle driver, pure Rust,
//! no native OCI libs required).
//!
//! The driver is synchronous, like the other SQL connectors.
//!
//! Row building goes through the shared [`crate::rowset`] module.

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use oracle::{Connection, Row};

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value};

fn ltype(decl: &str) -> LType {
    let d = decl.to_uppercase();
    if d.contains("NUMBER") || d.contains("DECIMAL") || d.contains("NUMERIC") {
        LType::Decimal(crate::rowset::DECIMAL_SCALE)
    } else if d.contains("FLOAT") || d.contains("BINARY_FLOAT") || d.contains("BINARY_DOUBLE") {
        LType::Float
    } else if d.contains("INTEGER") || d.contains("INT") {
        LType::Int
    } else if d.contains("DATE") {
        LType::Date
    } else if d.contains("TIMESTAMP") {
        LType::Timestamp
    } else if d.contains("RAW") || d.contains("BLOB") || d.contains("CLOB") {
        LType::Binary
    } else if d.contains("VARCHAR") || d.contains("CHAR") || d.contains("NCHAR") || d.contains("NCLOB") {
        LType::Text
    } else {
        LType::Text
    }
}

fn oracle_cell(row: &Row, i: usize) -> Value {
    // Read as text; NULLs become None -> Value::Null.
    match row.get::<_, String>(i) {
        Ok(s) => Value::Text(s),
        Err(_) => Value::Null,
    }
}

pub struct OracleConnector {
    name: String,
    user: String,
    password: String,
    connect_string: String,
}

impl OracleConnector {
    pub fn open(conninfo: &str) -> Result<Self> {
        let (user, password, connect_string) = parse_oracle_conninfo(conninfo)?;
        let conn = Connection::connect(&user, &password, &connect_string)
            .with_context(|| format!("connecting to oracle {connect_string}"))?;
        let _rs = conn.query("SELECT 1 FROM DUAL", &[])
            .context("probing oracle")?;
        drop(conn);

        Ok(Self { name: "oracle".to_string(), user, password, connect_string })
    }

    fn conn(&self) -> Result<Connection> {
        Connection::connect(&self.user, &self.password, &self.connect_string)
            .with_context(|| format!("connecting to oracle {}", self.connect_string))
    }

    fn columns(&self, table: &str) -> Result<Vec<(String, LType)>> {
        let conn = self.conn()?;
        let mut cols = Vec::new();
        let sql = format!(
            "SELECT column_name, data_type FROM all_tab_columns \
             WHERE table_name = UPPER('{table}') ORDER BY column_id"
        );
        let rs = conn.query(&sql, &[]).context("reading oracle columns")?;
        for row_result in rs {
            let row = row_result.context("reading column row")?;
            let name: String = row.get(0).context("reading column name")?;
            let decl: String = row.get(1).context("reading column type")?;
            if name.is_empty() { continue; }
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
        let conn = self.conn()?;
        let sel = cols.iter().map(|(c, _)| format!("\"{c}\"")).collect::<Vec<_>>().join(", ");
        let mut sql = format!("SELECT {sel} FROM \"{table}\"");
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" FETCH FIRST {n} ROWS ONLY");
        }

        let mut builder = TableBuilder::new(cols);
        let ncol = cols.len();
        let rs = conn.query(&sql, &[]).context("reading oracle data rows")?;
        for row_result in rs {
            let row = row_result.context("reading data row")?;
            for i in 0..ncol {
                builder.push_cell(i, oracle_cell(&row, i));
            }
        }
        builder.finish()
    }
}

impl Connector for OracleConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let conn = self.conn()?;
        let mut out = Vec::new();
        let sql = "SELECT table_name FROM all_tables WHERE owner = USER ORDER BY table_name";
        let rs = conn.query(sql, &[]).context("listing oracle tables")?;
        for row_result in rs {
            let row = row_result.context("reading table row")?;
            let name: String = row.get(0).context("reading table name")?;
            if !name.is_empty() { out.push(name); }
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
        let _stmt: oracle::Statement = conn.execute(sql, &[]).context("executing oracle write")?;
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
        let sel = cols.iter().map(|(c, _)| format!("\"{c}\"")).collect::<Vec<_>>().join(", ");
        let mut sql = format!("SELECT {sel} FROM \"{table}\"");
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" FETCH FIRST {n} ROWS ONLY");
        }
        let user = self.user.clone();
        let password = self.password.clone();
        let connect_string = self.connect_string.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<RecordBatch>>(4);
        std::thread::spawn(move || {
            let run = || -> Result<()> {
                let conn = Connection::connect(&user, &password, &connect_string)
                    .context("connecting to oracle")?;
                let rs = conn.query(&sql, &[]).context("reading oracle data rows")?;
                let mut tb = TableBuilder::new(&cols);
                let mut n = 0usize;
                for row_result in rs {
                    let row = row_result.context("reading data row")?;
                    for i in 0..cols.len() {
                        tb.push_cell(i, oracle_cell(&row, i));
                    }
                    n += 1;
                    if n >= BATCH {
                        let full = std::mem::replace(&mut tb, TableBuilder::new(&cols));
                        if tx.send(full.finish()).is_err() { return Ok(()); }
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

/// Parse an Oracle conninfo string into (user, password, connect_string).
///
/// Accepted forms:
///   - "user/pass@host:port/service_name"
///   - "user=...,password=...,connect_string=..."
fn parse_oracle_conninfo(conninfo: &str) -> Result<(String, String, String)> {
    if let Some(at) = conninfo.find('@') {
        let left = &conninfo[..at];
        let cs = conninfo[at + 1..].to_string();
        if let Some(slash) = left.find('/') {
            let user = left[..slash].to_string();
            let password = left[slash + 1..].to_string();
            Ok((user, password, cs))
        } else {
            anyhow::bail!("oracle conninfo missing password (expected user/pass@connect_string)");
        }
    } else {
        let mut user = None;
        let mut password = None;
        let mut connect_string = None;
        for kv in conninfo.split(',') {
            let kv = kv.trim();
            let (k, v) = kv.split_once('=')
                .ok_or_else(|| anyhow::anyhow!("invalid oracle conninfo entry: {kv}"))?;
            match k {
                "user" => user = Some(v.to_string()),
                "password" => password = Some(v.to_string()),
                "connect_string" => connect_string = Some(v.to_string()),
                _ => {}
            }
        }
        Ok((user.context("oracle conninfo missing 'user'")?,
            password.context("oracle conninfo missing 'password'")?,
            connect_string.context("oracle conninfo missing 'connect_string'")?))
    }
}
