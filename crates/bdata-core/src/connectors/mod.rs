//! The connector extension point — the heart of the open core.

pub mod elastic;
pub mod files;
pub mod graphql;
pub mod mongo;
pub mod mysql;
pub mod postgres;
pub mod redis;
pub mod rest;
pub mod sqlite;
pub mod duckdb;
pub mod oracle;
pub mod snowflake;
pub mod bigquery;
pub mod kafka;
pub mod sqlserver;
pub mod cassandra;

use anyhow::Result;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;

/// A data source the federation engine can read from.
///
/// Connectors are `Send + Sync` so the engine and the DataFusion
/// `TableProvider` can share them behind an `Arc`.
pub trait Connector: Send + Sync {
    /// Short identifier of the source type, e.g. `"sqlite"`.
    fn name(&self) -> &str;

    /// Names of the queryable tables in this source.
    fn list_tables(&self) -> Result<Vec<String>>;

    /// Read a whole table into an Arrow record batch.
    fn scan(&self, table: &str) -> Result<RecordBatch>;

    /// The table's schema. Default reads it from a full scan; SQL
    /// connectors override it with a cheap metadata query.
    fn schema(&self, table: &str) -> Result<SchemaRef> {
        Ok(self.scan(table)?.schema())
    }

    /// Read a table, pushing work to the source where possible:
    /// `projection` = columns to return (in order) or all; `filters` =
    /// SQL predicate fragments to AND into a WHERE clause; `limit`.
    ///
    /// The default ignores the hints and does a full scan — correct but
    /// not optimised. SQL connectors override this to push down.
    /// Correctness never depends on it: the engine re-applies filters.
    fn scan_opts(
        &self,
        table: &str,
        projection: Option<&[String]>,
        filters: &[String],
        limit: Option<usize>,
    ) -> Result<RecordBatch> {
        let _ = (projection, filters, limit);
        self.scan(table)
    }

    /// Read a table as a stream of Arrow batches, pushing work to the
    /// source as `scan_opts` does. The default yields a single batch;
    /// connectors that can read incrementally (e.g. SQLite) override this
    /// to emit many bounded batches, so large results never materialise
    /// fully in memory.
    fn scan_batches(
        &self,
        table: &str,
        projection: Option<&[String]>,
        filters: &[String],
        limit: Option<usize>,
    ) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>> {
        Ok(Box::new(std::iter::once(self.scan_opts(table, projection, filters, limit))))
    }

    /// Execute a write statement (UPDATE/DELETE/INSERT) against the
    /// source in its own dialect, returning the number of affected
    /// rows. Default: refused (read-only source). Writes are additionally
    /// gated by the engine's read-only switch.
    fn execute(&self, _sql: &str) -> Result<u64> {
        anyhow::bail!("connector {:?} does not support writes", self.name())
    }
}
