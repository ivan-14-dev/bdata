//! Built-in Snowflake connector (`snowflake-connector-rs`).
//!
//! The driver is async (tokio); each operation creates a short-lived
//! runtime and blocks on it, mirroring the sync open-per-call pattern of
//! the other SQL connectors.
//!
//! Row building goes through the shared [`crate::rowset`] module.

use std::collections::HashMap;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use snowflake_connector_rs::{
    SnowflakeAuthMethod, SnowflakeClient, SnowflakeClientConfig,
};

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value};

fn ltype(decl: &str) -> LType {
    let d = decl.to_uppercase();
    if d.contains("NUMBER") || d.contains("DECIMAL") || d.contains("NUMERIC") {
        LType::Decimal(crate::rowset::DECIMAL_SCALE)
    } else if d.contains("FLOAT") || d.contains("DOUBLE") || d.contains("REAL") {
        LType::Float
    } else if d.contains("INT") {
        LType::Int
    } else if d.contains("DATE") {
        LType::Date
    } else if d.contains("TIMESTAMP") || d.contains("DATETIME") {
        LType::Timestamp
    } else if d.contains("TIME") {
        LType::Time
    } else if d.contains("BINARY") || d.contains("BLOB") {
        LType::Binary
    } else if d.contains("VARCHAR") || d.contains("CHAR") || d.contains("TEXT") || d.contains("STRING") {
        LType::Text
    } else if d.contains("BOOLEAN") || d.contains("BOOL") {
        LType::Bool
    } else {
        LType::Text
    }
}

pub struct SnowflakeConnector {
    name: String,
    username: String,
    password: String,
    account: String,
    warehouse: String,
    database: String,
    schema: String,
    role: Option<String>,
}

impl SnowflakeConnector {
    pub fn open(conninfo: &str) -> Result<Self> {
        let fields = parse_kv_conninfo(conninfo)?;
        let username = fields.get("user").cloned()
            .context("snowflake conninfo missing 'user'")?;
        let password = fields.get("password").cloned()
            .context("snowflake conninfo missing 'password'")?;
        let account = fields.get("account").cloned()
            .context("snowflake conninfo missing 'account'")?;
        let warehouse = fields.get("warehouse").cloned().unwrap_or_default();
        let database = fields.get("database").cloned().unwrap_or_default();
        let schema = fields.get("schema").cloned().unwrap_or_default();
        let role = fields.get("role").cloned();

        let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
        let session = rt.block_on(create_session(&username, &password, &account,
            &warehouse, &database, &schema, role.as_deref()))
            .context("connecting to snowflake")?;
        let _rows: Vec<snowflake_connector_rs::SnowflakeRow> = rt.block_on(
            session.query("SELECT 1")
        ).context("probing snowflake")?;
        drop(session);

        Ok(Self { name: "snowflake".to_string(), username, password, account,
            warehouse, database, schema, role })
    }

    fn session(&self) -> Result<snowflake_connector_rs::SnowflakeSession> {
        let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
        let session = rt.block_on(create_session(&self.username, &self.password, &self.account,
            &self.warehouse, &self.database, &self.schema, self.role.as_deref()))
            .context("connecting to snowflake")?;
        Ok(session)
    }

    fn columns(&self, table: &str) -> Result<Vec<(String, LType)>> {
        let session = self.session()?;
        let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
        let sql = format!(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = UPPER('{table}') ORDER BY ordinal_position"
        );
        let rows: Vec<snowflake_connector_rs::SnowflakeRow> = rt.block_on(session.query(sql.as_str()))
            .context("reading snowflake columns")?;
        drop(session);
        let mut cols = Vec::new();
        for row in rows {
            let name: String = row.get("COLUMN_NAME").unwrap_or_default();
            let decl: String = row.get("DATA_TYPE").unwrap_or_default();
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
        let session = self.session()?;
        let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
        let sel = cols.iter().map(|(c, _)| format!("\"{c}\"")).collect::<Vec<_>>().join(", ");
        let mut sql = format!("SELECT {sel} FROM \"{table}\"");
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" LIMIT {n}");
        }
        let rows: Vec<snowflake_connector_rs::SnowflakeRow> = rt.block_on(session.query(sql.as_str()))
            .context("reading snowflake data rows")?;
        drop(session);

        let mut builder = TableBuilder::new(cols);
        let ncol = cols.len();
        for row in rows {
            for i in 0..ncol {
                let col_name = &cols[i].0;
                let v: String = row.get(col_name).unwrap_or_default();
                builder.push_cell(i, Value::Text(v));
            }
        }
        builder.finish()
    }
}

impl Connector for SnowflakeConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let session = self.session()?;
        let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
        let sql = "SELECT table_name FROM information_schema.tables ORDER BY table_name";
        let rows: Vec<snowflake_connector_rs::SnowflakeRow> = rt.block_on(session.query(sql))
            .context("listing snowflake tables")?;
        drop(session);
        let mut out = Vec::new();
        for row in rows {
            let name: String = row.get("TABLE_NAME").unwrap_or_default();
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
        let session = self.session()?;
        let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
        rt.block_on(session.query(sql)).context("executing snowflake write")?;
        drop(session);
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
            sql += &format!(" LIMIT {n}");
        }
        let username = self.username.clone();
        let password = self.password.clone();
        let account = self.account.clone();
        let warehouse = self.warehouse.clone();
        let database = self.database.clone();
        let schema = self.schema.clone();
        let role = self.role.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<RecordBatch>>(4);
        std::thread::spawn(move || {
            let run = || -> Result<()> {
                let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
                let client = SnowflakeClient::new(
                    &username,
                    SnowflakeAuthMethod::Password(password),
                    SnowflakeClientConfig {
                        account,
                        role: role.clone(),
                        warehouse: Some(warehouse),
                        database: Some(database),
                        schema: Some(schema),
                    },
                ).context("creating snowflake client")?;
                let session = rt.block_on(client.create_session())
                    .context("creating snowflake session")?;
                let rows: Vec<snowflake_connector_rs::SnowflakeRow> = rt.block_on(session.query(sql.as_str()))
                    .context("reading snowflake data rows")?;
                drop(session);
                let mut tb = TableBuilder::new(&cols);
                let mut n = 0usize;
                for row in rows {
                    for i in 0..cols.len() {
                        let col_name = &cols[i].0;
                        let v: String = row.get(col_name).unwrap_or_default();
                        tb.push_cell(i, Value::Text(v));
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

fn parse_kv_conninfo(conninfo: &str) -> Result<HashMap<String, String>> {
    let mut m = HashMap::new();
    for kv in conninfo.split(',') {
        let kv = kv.trim();
        if kv.is_empty() { continue; }
        let (k, v) = kv.split_once('=')
            .ok_or_else(|| anyhow::anyhow!("invalid snowflake conninfo entry: {kv}"))?;
        m.insert(k.trim().to_string(), v.trim().to_string());
    }
    Ok(m)
}

async fn create_session(
    username: &str, password: &str, account: &str,
    warehouse: &str, database: &str, schema: &str, role: Option<&str>,
) -> Result<snowflake_connector_rs::SnowflakeSession>
{
    let client = SnowflakeClient::new(
        username,
        SnowflakeAuthMethod::Password(password.to_string()),
        SnowflakeClientConfig {
            account: account.to_string(),
            role: role.map(|r| r.to_string()),
            warehouse: Some(warehouse.to_string()),
            database: Some(database.to_string()),
            schema: Some(schema.to_string()),
        },
    ).context("creating snowflake client")?;
    let session = client.create_session().await.context("creating snowflake session")?;
    Ok(session)
}
