//! The connector extension point — the heart of the open core.
//!
//! Every data source implements [`Connector`]. Built-in connectors ship
//! here; proprietary connectors (Oracle, Snowflake…) live in a separate
//! crate that depends on this one and implements the same trait, linked
//! into the enterprise build. The open edition ships without them.

pub mod files;
pub mod postgres;
pub mod sqlite;

use anyhow::Result;
use datafusion::arrow::record_batch::RecordBatch;

/// A data source the federation engine can read from.
///
/// `scan` returns the table materialised as an Arrow [`RecordBatch`],
/// which the engine registers in DataFusion so it can be joined with
/// other sources. Connectors are `Send` so the engine can hold them
/// behind a boxed trait object.
pub trait Connector: Send {
    /// Short identifier of the source type, e.g. `"sqlite"`.
    fn name(&self) -> &str;

    /// Names of the queryable tables in this source.
    fn list_tables(&self) -> Result<Vec<String>>;

    /// Read a whole table into an Arrow record batch.
    fn scan(&self, table: &str) -> Result<RecordBatch>;
}
