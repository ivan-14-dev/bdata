//! Built-in BigQuery connector (`google-cloud-bigquery`).
//!
//! The client is async (tokio); each operation creates a short-lived
//! runtime and blocks on it.
//!
//! Row building goes through the shared [`crate::rowset`] module. All
//! values are read as strings from BigQuery's typed rows.

use std::collections::BTreeMap;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use google_cloud_bigquery::client::BigQuery;
use google_cloud_bigquery::query::Row;

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value};

fn bq_ltype(type_name: &str) -> LType {
    let t = type_name.to_uppercase();
    if t == "INT64" || t == "INTEGER" || t == "INT" || t == "SMALLINT" || t == "BIGINT" {
        LType::Int
    } else if t == "FLOAT64" || t == "FLOAT" || t == "DOUBLE" || t == "NUMERIC" || t == "BIGNUMERIC" || t == "DECIMAL" {
        LType::Float
    } else if t == "BOOL" || t == "BOOLEAN" {
        LType::Bool
    } else if t == "DATE" {
        LType::Date
    } else if t == "TIME" {
        LType::Time
    } else if t == "DATETIME" || t == "TIMESTAMP" {
        LType::Timestamp
    } else if t == "BYTES" || t == "BLOB" {
        LType::Binary
    } else if t == "ARRAY" {
        LType::List
    } else {
        LType::Text
    }
}

fn bq_cell(s: Option<String>) -> Value {
    match s {
        Some(s) => Value::Text(s),
        None => Value::Null,
    }
}

pub struct BigQueryConnector {
    name: String,
    project_id: String,
    dataset_id: String,
}

impl BigQueryConnector {
    pub fn open(conninfo: &str) -> Result<Self> {
        let fields = parse_kv_conninfo(conninfo)?;
        let project_id = fields.get("project").cloned()
            .context("bigquery conninfo missing 'project'")?;
        let dataset_id = fields.get("dataset").cloned()
            .context("bigquery conninfo missing 'dataset'")?;

        // Probe: instantiate a client and run a trivial query.
        let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
        let client = rt.block_on(create_bigquery_client(&project_id))
            .context("creating bigquery client")?;
        let _rows: Vec<String> = rt.block_on(query_bigquery_first_col(&client, &project_id, "SELECT 1 AS one"))
            .context("probing bigquery")?;
        drop(client);

        Ok(Self { name: "bigquery".to_string(), project_id, dataset_id })
    }

    fn client(&self) -> Result<BigQuery> {
        let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
        let client = rt.block_on(create_bigquery_client(&self.project_id))
            .context("creating bigquery client")?;
        Ok(client)
    }

    fn columns(&self, table: &str) -> Result<Vec<(String, LType)>> {
        let client = self.client()?;
        let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
        let sql = format!(
            "SELECT column_name, data_type FROM `{project}.{dataset}.INFORMATION_SCHEMA.COLUMNS` \
             WHERE table_name = '{table}' ORDER BY ordinal_position",
            project = self.project_id, dataset = self.dataset_id, table = table);
        let rows: Vec<Row> = rt.block_on(query_bigquery_rows(&client, &self.project_id, &sql))
            .context("reading bigquery columns")?;
        drop(client);
        let mut cols = Vec::new();
        for row in rows {
            let name: String = row.get::<String>(0).unwrap_or_default();
            let type_name: String = row.get::<String>(1).unwrap_or_default();
            if name.is_empty() { continue; }
            cols.push((name, bq_ltype(&type_name)));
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
        let client = self.client()?;
        let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
        let sel = cols.iter().map(|(c, _)| format!("\"{c}\"")).collect::<Vec<_>>().join(", ");
        let mut sql = format!("SELECT {sel} FROM `{project}.{dataset}.{table}`",
            project = self.project_id, dataset = self.dataset_id);
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" LIMIT {n}");
        }
        let rows: Vec<Row> = rt.block_on(query_bigquery_rows(&client, &self.project_id, &sql))
            .context("reading bigquery data rows")?;
        drop(client);

        let mut builder = TableBuilder::new(cols);
        let ncol = cols.len();
        for row in rows {
            for i in 0..ncol {
                let v: Option<String> = row.get::<String>(i).ok();
                builder.push_cell(i, bq_cell(v));
            }
        }
        builder.finish()
    }
}

impl Connector for BigQueryConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let client = self.client()?;
        let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
        let sql = format!(
            "SELECT table_name FROM `{project}.{dataset}.INFORMATION_SCHEMA.TABLES` ORDER BY table_name",
            project = self.project_id, dataset = self.dataset_id);
        let rows: Vec<Row> = rt.block_on(query_bigquery_rows(&client, &self.project_id, &sql))
            .context("listing bigquery tables")?;
        drop(client);
        let mut out = Vec::new();
        for row in rows {
            let name: String = row.get::<String>(0).unwrap_or_default();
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

    fn execute(&self, _sql: &str) -> Result<u64> {
        anyhow::bail!("bigquery connector does not support writes (read-only)");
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
        let mut sql = format!("SELECT {sel} FROM `{project}.{dataset}.{table}`",
            project = self.project_id, dataset = self.dataset_id);
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" LIMIT {n}");
        }
        let project_id = self.project_id.clone();
        let dataset_id = self.dataset_id.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<RecordBatch>>(4);
        std::thread::spawn(move || {
            let run = || -> Result<()> {
                let rt = tokio::runtime::Runtime::new().context("creating tokio runtime")?;
                let client = rt.block_on(create_bigquery_client(&project_id))
                    .context("creating bigquery client")?;
                let rows: Vec<Row> = rt.block_on(query_bigquery_rows(&client, &project_id, &sql))
                    .context("reading bigquery data rows")?;
                drop(client);
                let mut tb = TableBuilder::new(&cols);
                let mut n = 0usize;
                for row in rows {
                    for i in 0..cols.len() {
                        let v: Option<String> = row.get::<String>(i).ok();
                        tb.push_cell(i, bq_cell(v));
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

fn parse_kv_conninfo(conninfo: &str) -> Result<BTreeMap<String, String>> {
    let mut m = BTreeMap::new();
    for kv in conninfo.split(',') {
        let kv = kv.trim();
        if kv.is_empty() { continue; }
        let (k, v) = kv.split_once('=')
            .ok_or_else(|| anyhow::anyhow!("invalid bigquery conninfo entry: {kv}"))?;
        m.insert(k.trim().to_string(), v.trim().to_string());
    }
    Ok(m)
}

// ---- BigQuery async driver helpers ----

async fn create_bigquery_client(project_id: &str)
    -> Result<BigQuery>
{
    let client = BigQuery::builder()
        .with_project_id(project_id)
        .build()
        .await
        .context("bigquery client creation")?;
    Ok(client)
}

async fn query_bigquery_first_col(
    client: &BigQuery,
    project_id: &str,
    sql: &str,
) -> Result<Vec<String>>
{
    let rows = query_bigquery_rows(client, project_id, sql).await?;
    Ok(rows.into_iter().filter_map(|r| r.get::<String>(0).ok()).collect())
}

async fn query_bigquery_rows(
    client: &BigQuery,
    project_id: &str,
    sql: &str,
) -> Result<Vec<Row>>
{
    let mut stream = client.query(sql).until_done().await
        .context("bigquery query job")?
        .read();
    let mut out = Vec::new();
    while let Some(row_result) = stream.next().await {
        let row = row_result.context("reading bigquery row")?;
        out.push(row);
    }
    Ok(out)
}
