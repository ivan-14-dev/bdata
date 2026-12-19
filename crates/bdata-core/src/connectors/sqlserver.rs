//! Built-in SQL Server / Azure SQL connector (`tds-driver`, pure Rust TDS
//! client, no native libs required).
//!
//! The driver is async (tokio + TCP); each operation creates a short-lived
//! runtime and blocks on it, mirroring the sync open-per-call pattern of
//! the other SQL connectors.
//!
//! Row building goes through the shared [`crate::rowset`] module. All
//! values are read as strings via `row.get::<&str, _>(i)` which returns
//! `Option<&str>`.

use std::collections::BTreeMap;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use futures_util::stream::StreamExt;
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use tds_driver::{AuthMethod, Client, Config, QueryItem};

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value};

fn mssql_ltype(type_name: &str) -> LType {
    let t = type_name.to_uppercase();
    if t == "INT" || t == "BIGINT" || t == "SMALLINT" || t == "TINYINT" || t == "BIT" {
        LType::Int
    } else if t == "FLOAT" || t == "REAL" || t == "NUMERIC" || t == "DECIMAL" || t == "MONEY" || t == "SMALLMONEY" {
        LType::Float
    } else if t == "DATE" {
        LType::Date
    } else if t == "DATETIME" || t == "DATETIME2" || t == "SMALLDATETIME" || t == "DATETIMEOFFSET" || t == "TIME" {
        LType::Timestamp
    } else if t == "BINARY" || t == "VARBINARY" || t == "IMAGE" {
        LType::Binary
    } else if t == "CHAR" || t == "VARCHAR" || t == "NCHAR" || t == "NVARCHAR" || t == "TEXT" || t == "NTEXT" || t == "UNIQUEIDENTIFIER" || t == "XML" || t == "JSON" {
        LType::Text
    } else {
        LType::Text
    }
}

fn mssql_cell(s: Option<&str>) -> Value {
    match s {
        Some(s) => Value::Text(s.to_string()),
        None => Value::Null,
    }
}

pub struct SqlServerConnector {
    name: String,
    host: String,
    port: u16,
    database: String,
    user: String,
    password: String,
}

impl SqlServerConnector {
    pub fn open(conninfo: &str) -> Result<Self> {
        let fields = parse_conninfo(conninfo)?;
        let host = fields.get("host").or_else(|| fields.get("server")).cloned()
            .context("sqlserver conninfo missing 'host' or 'server'")?;
        let port = fields.get("port").and_then(|p| p.parse().ok()).unwrap_or(1433);
        let database = fields.get("database").cloned().unwrap_or_else(|| "master".to_string());
        let user = fields.get("user").cloned()
            .context("sqlserver conninfo missing 'user'")?;
        let password = fields.get("password").cloned()
            .context("sqlserver conninfo missing 'password'")?;

        // Probe: connect and run SELECT 1
        let rt = Self::rt()?;
        let _n: i32 = rt.block_on(probe_sqlserver(&host, port, &database, &user, &password))
            .context("probing sqlserver")?;

        Ok(Self { name: "sqlserver".to_string(), host, port, database, user, password })
    }

    fn rt() -> Result<tokio::runtime::Runtime> {
        tokio::runtime::Runtime::new().context("creating tokio runtime")
    }

    async fn async_connect(
        host: &str, port: u16, database: &str, user: &str, password: &str,
    ) -> Result<Client<Compat<TcpStream>>> {
        let mut config = Config::new();
        config.host(host);
        config.port(port);
        config.database(database);
        config.authentication(AuthMethod::sql_server(user, password));
        let addr = config.get_addr();
        let tcp = TcpStream::connect(&addr).await
            .with_context(|| format!("connecting to sqlserver {addr}"))?;
        tcp.set_nodelay(true)?;
        let client = Client::connect(config, tcp.compat_write()).await
            .with_context(|| format!("connecting to sqlserver {addr}"))?;
        Ok(client)
    }

    fn columns(&self, table: &str) -> Result<Vec<(String, LType)>> {
        let rt = Self::rt()?;
        let host = self.host.clone();
        let database = self.database.clone();
        let user = self.user.clone();
        let password = self.password.clone();
        let port = self.port;
        let mut client = rt.block_on(Self::async_connect(&host, port, &database, &user, &password))?;
        let sql = format!(
            "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS \
             WHERE TABLE_NAME = '{table}' ORDER BY ORDINAL_POSITION"
        );
        let mut stream = rt.block_on(client.simple_query(&sql))
            .context("reading sqlserver columns")?;
        let mut cols = Vec::new();
        while let Some(item) = rt.block_on(stream.next()) {
            let item = item.context("reading column row")?;
            if let QueryItem::Row(row) = item {
                let name: Option<&str> = row.get::<&str, _>(0);
                let decl: Option<&str> = row.get::<&str, _>(1);
                let name = match name { Some(n) => n, None => continue };
                let decl = match decl { Some(d) => d, None => continue };
                if name.is_empty() { continue; }
                cols.push((name.to_string(), mssql_ltype(&decl)));
            }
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
        let rt = Self::rt()?;
        let host = self.host.clone();
        let database = self.database.clone();
        let user = self.user.clone();
        let password = self.password.clone();
        let port = self.port;
        let mut client = rt.block_on(Self::async_connect(&host, port, &database, &user, &password))?;
        let sel = cols.iter().map(|(c, _)| format!("[{c}]")).collect::<Vec<_>>().join(", ");
        let mut sql = format!("SELECT {sel} FROM [{table}]");
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" OFFSET 0 ROWS FETCH FIRST {n} ROWS ONLY");
        }
        let mut stream = rt.block_on(client.simple_query(&sql))
            .context("reading sqlserver data rows")?;
        let mut builder = TableBuilder::new(cols);
        let ncol = cols.len();
        while let Some(item) = rt.block_on(stream.next()) {
            let item = item.context("reading data row")?;
            if let QueryItem::Row(row) = item {
                for i in 0..ncol {
                    let v: Option<&str> = row.get::<&str, _>(i);
                    builder.push_cell(i, mssql_cell(v));
                }
            }
        }
        builder.finish()
    }
}

impl Connector for SqlServerConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let rt = Self::rt()?;
        let host = self.host.clone();
        let database = self.database.clone();
        let user = self.user.clone();
        let password = self.password.clone();
        let port = self.port;
        let mut client = rt.block_on(Self::async_connect(&host, port, &database, &user, &password))?;
        let sql = "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME";
        let mut stream = rt.block_on(client.simple_query(sql))
            .context("listing sqlserver tables")?;
        let mut out = Vec::new();
        while let Some(item) = rt.block_on(stream.next()) {
            let item = item.context("reading table row")?;
            if let QueryItem::Row(row) = item {
                let name: Option<&str> = row.get::<&str, _>(0);
                if let Some(n) = name { if !n.is_empty() { out.push(n.to_string()); } }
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
        let rt = Self::rt()?;
        let host = self.host.clone();
        let database = self.database.clone();
        let user = self.user.clone();
        let password = self.password.clone();
        let port = self.port;
        let mut client = rt.block_on(Self::async_connect(&host, port, &database, &user, &password))?;
        let _result = rt.block_on(client.execute(sql, &[]))
            .context("executing sqlserver write")?;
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
        let sel = cols.iter().map(|(c, _)| format!("[{c}]")).collect::<Vec<_>>().join(", ");
        let mut sql = format!("SELECT {sel} FROM [{table}]");
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" OFFSET 0 ROWS FETCH FIRST {n} ROWS ONLY");
        }
        let host = self.host.clone();
        let port = self.port;
        let database = self.database.clone();
        let user = self.user.clone();
        let password = self.password.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<RecordBatch>>(4);
        std::thread::spawn(move || {
            let run = || -> Result<()> {
                let rt = Self::rt()?;
                let mut client = rt.block_on(Self::async_connect(&host, port, &database, &user, &password))?;
                let mut stream = rt.block_on(client.simple_query(&sql))
                    .context("reading sqlserver data rows")?;
                let mut tb = TableBuilder::new(&cols);
                let mut n = 0usize;
                while let Some(item) = rt.block_on(stream.next()) {
                    let item = item.context("reading data row")?;
                    if let QueryItem::Row(row) = item {
                        for i in 0..cols.len() {
                            let v: Option<&str> = row.get::<&str, _>(i);
                            tb.push_cell(i, mssql_cell(v));
                        }
                        n += 1;
                        if n >= BATCH {
                            let full = std::mem::replace(&mut tb, TableBuilder::new(&cols));
                            if tx.send(full.finish()).is_err() { return Ok(()); }
                            n = 0;
                        }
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

/// Parse a SQL Server conninfo string into key-value fields.
///
/// Accepted forms:
///   - "host=...,port=1433,database=...,user=...,password=..."
///   - "server=host,port/database user=... password=..." (ADO-style, simplified)
fn parse_conninfo(conninfo: &str) -> Result<BTreeMap<String, String>> {
    let mut m = BTreeMap::new();
    if conninfo.starts_with("server=") {
        let rest = &conninfo[7..];
        let (server_part, rest_after_db) = rest.split_once('/').unwrap_or((rest, ""));
        let (host_part, port_part) = server_part.split_once(',').unwrap_or((server_part, "1433"));
        m.insert("host".to_string(), host_part.trim().to_string());
        m.insert("port".to_string(), port_part.trim().to_string());
        for token in rest_after_db.split_whitespace() {
            if let Some((k, v)) = token.split_once('=') {
                m.insert(k.trim().to_string(), v.trim().to_string());
            }
        }
        return Ok(m);
    }
    for kv in conninfo.split(',') {
        let kv = kv.trim();
        if kv.is_empty() { continue; }
        let (k, v) = kv.split_once('=')
            .ok_or_else(|| anyhow::anyhow!("invalid sqlserver conninfo entry: {kv}"))?;
        m.insert(k.trim().to_string(), v.trim().to_string());
    }
    Ok(m)
}

/// Probe SQL Server by connecting and running SELECT 1.
async fn probe_sqlserver(
    host: &str, port: u16, database: &str, user: &str, password: &str,
) -> Result<i32>
{
    let mut client = SqlServerConnector::async_connect(host, port, database, user, password).await?;
    let mut stream = client.simple_query("SELECT 1 AS one").await
        .context("probing sqlserver")?;
    if let Some(item) = stream.next().await.transpose()? {
        if let QueryItem::Row(row) = item {
            let v: Option<i32> = row.get::<i32, _>(0);
            Ok(v.unwrap_or(0))
        } else {
            Ok(0)
        }
    } else {
        Ok(0)
    }
}
