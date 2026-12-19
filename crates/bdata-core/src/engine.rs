//! Cross-source federation engine — BDATA's signature capability.
//!
//! Each connector's table is materialised into a DataFusion in-memory
//! table, so one SQL query can join data from several independent
//! sources. DataFusion handles planning, execution and the joins.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{anyhow, Result};
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::prelude::{SessionConfig, SessionContext};
use tokio::runtime::Runtime;

use crate::connectors::Connector;
use crate::provider::ConnectorTable;

/// Column names and string-rendered rows of a query result.
pub type Rows = (Vec<String>, Vec<Vec<String>>);

pub struct FederationEngine {
    ctx: SessionContext,
    rt: Runtime,
    sources: HashMap<String, Arc<dyn Connector>>,
    loaded: HashMap<String, Vec<String>>,
    read_only: bool,
}

impl FederationEngine {
    pub fn new() -> Result<Self> {
        // Enable information_schema so callers (and the visual explorer)
        // can introspect loaded tables and columns via SQL.
        let config = SessionConfig::new().with_information_schema(true);
        Ok(Self {
            ctx: SessionContext::new_with_config(config),
            rt: Runtime::new()?,
            sources: HashMap::new(),
            loaded: HashMap::new(),
            read_only: true,
        })
    }

    /// Remove a source and drop every view it had loaded.
    pub fn remove_source(&mut self, alias: &str) -> Result<()> {
        if let Some(views) = self.loaded.remove(alias) {
            for v in views {
                let _ = self.ctx.deregister_table(v.as_str());
            }
        }
        self.sources.remove(alias);
        Ok(())
    }

    /// Allow or forbid write statements. Writes are forbidden by default.
    pub fn set_read_only(&mut self, read_only: bool) {
        self.read_only = read_only;
    }

    /// Run a write statement (UPDATE/DELETE/INSERT) against a source, in
    /// its own SQL dialect. Refused while the engine is read-only.
    pub fn execute(&self, alias: &str, sql: &str) -> Result<u64> {
        if self.read_only {
            anyhow::bail!("engine is read-only; call set_read_only(false) to allow writes");
        }
        let conn = self
            .sources
            .get(alias)
            .ok_or_else(|| anyhow!("unknown source {alias:?}"))?;
        conn.execute(sql)
    }

    /// Save a reusable named view defined by a federated SQL query.
    pub fn create_view(&self, name: &str, sql: &str) -> Result<()> {
        self.rt.block_on(async {
            self.ctx
                .sql(&format!("CREATE OR REPLACE VIEW \"{name}\" AS {sql}"))
                .await?
                .collect()
                .await?;
            Ok::<_, anyhow::Error>(())
        })
    }

    /// Register a connector under an alias (e.g. `"rh"`, `"ventes"`).
    pub fn add_source(&mut self, alias: &str, connector: Box<dyn Connector>) {
        self.sources.insert(alias.to_string(), Arc::from(connector));
    }

    /// Catalog: every registered source and its tables.
    pub fn sources(&self) -> Result<Vec<(String, Vec<String>)>> {
        let mut out = Vec::new();
        for (alias, conn) in &self.sources {
            out.push((alias.clone(), conn.list_tables()?));
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    /// Register one source table as the view `{alias}_{table}`, backed
    /// by a pushdown-aware provider (projection/filters go to the source).
    pub fn load(&mut self, alias: &str, table: &str) -> Result<String> {
        let conn = self
            .sources
            .get(alias)
            .ok_or_else(|| anyhow!("unknown source {alias:?}"))?
            .clone();
        let schema = conn.schema(table)?;
        let view = format!("{alias}_{table}");
        let provider = Arc::new(ConnectorTable::new(conn, table.to_string(), schema));
        // Idempotent: a re-load (e.g. after ALTER TABLE) refreshes the schema.
        let _ = self.ctx.deregister_table(view.as_str());
        self.ctx.register_table(view.clone(), provider)?;
        let views = self.loaded.entry(alias.to_string()).or_default();
        if !views.contains(&view) {
            views.push(view.clone());
        }
        Ok(view)
    }

    /// Run federated SQL over everything loaded so far.
    pub fn sql(&self, query: &str) -> Result<Rows> {
        self.rt.block_on(async {
            let df = self.ctx.sql(query).await?;
            let batches = df.collect().await?;

            let mut names: Vec<String> = Vec::new();
            let mut rows: Vec<Vec<String>> = Vec::new();
            let opts = FormatOptions::default();

            for batch in &batches {
                if names.is_empty() {
                    names = batch
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| f.name().clone())
                        .collect();
                }
                let formatters: Vec<ArrayFormatter> = batch
                    .columns()
                    .iter()
                    .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts))
                    .collect::<std::result::Result<_, _>>()?;
                for r in 0..batch.num_rows() {
                    let row = formatters.iter().map(|f| f.value(r).to_string()).collect();
                    rows.push(row);
                }
            }
            Ok::<_, anyhow::Error>((names, rows))
        })
    }

    /// Run federated SQL and return the typed result as an Arrow IPC
    /// stream. Python reads these bytes straight into a Polars/pandas
    /// DataFrame, preserving column types (unlike [`sql`], which
    /// stringifies everything).
    pub fn sql_ipc(&self, query: &str) -> Result<Vec<u8>> {
        self.rt.block_on(async {
            let df = self.ctx.sql(query).await?;
            let batches = df.collect().await?;
            let schema = match batches.first() {
                Some(b) => b.schema(),
                None => Arc::new(Schema::empty()),
            };

            let mut buf: Vec<u8> = Vec::new();
            {
                let mut writer = StreamWriter::try_new(&mut buf, schema.as_ref())?;
                for batch in &batches {
                    writer.write(batch)?;
                }
                writer.finish()?;
            }
            Ok::<_, anyhow::Error>(buf)
        })
    }

    /// Return the DataFusion physical plan for a federated query (EXPLAIN),
    /// as a text string. Read-only: never mutates sources.
    pub fn explain(&self, query: &str) -> Result<String> {
        let plan = self.rt.block_on(async {
            let df = self.ctx.sql(query).await?;
            let explained = df.explain(false, false)?;
            explained.collect().await
        })?;
        let mut lines = Vec::new();
        for batch in plan {
            let schema = batch.schema();
            let opts = FormatOptions::default();
            let formatters: Vec<ArrayFormatter> = batch
                .columns()
                .iter()
                .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts))
                .collect::<std::result::Result<_, _>>()?;
            for r in 0..batch.num_rows() {
                let row: Vec<String> = formatters
                    .iter()
                    .map(|f| f.value(r).to_string())
                    .collect();
                lines.push(row.join(" | "));
            }
        }
        Ok(lines.join("\n"))
    }
}
