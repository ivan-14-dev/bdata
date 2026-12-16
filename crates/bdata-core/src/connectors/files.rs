//! Built-in file connector: CSV and Parquet.
//!
//! One file = one logical table, named after the file stem. Reading is
//! synchronous: CSV via Arrow's CSV reader (schema inferred), Parquet
//! via the Parquet Arrow reader.

use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;

use anyhow::{anyhow, bail, Result};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::csv::reader::Format;
use datafusion::arrow::csv::ReaderBuilder;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::Connector;

#[derive(Clone, Copy)]
enum Kind {
    Csv,
    Parquet,
}

pub struct FileConnector {
    name: String,
    path: String,
    table: String,
    kind: Kind,
}

fn stem(path: &str) -> Result<String> {
    Path::new(path)
        .file_stem()
        .and_then(|s| s.to_str())
        .map(|s| s.to_string())
        .ok_or_else(|| anyhow!("cannot derive a table name from {path:?}"))
}

impl FileConnector {
    pub fn csv(path: &str) -> Result<Self> {
        Ok(Self {
            name: "file".into(),
            path: path.into(),
            table: stem(path)?,
            kind: Kind::Csv,
        })
    }

    pub fn parquet(path: &str) -> Result<Self> {
        Ok(Self {
            name: "file".into(),
            path: path.into(),
            table: stem(path)?,
            kind: Kind::Parquet,
        })
    }

    /// Pick the format from the file extension.
    pub fn open(path: &str) -> Result<Self> {
        match Path::new(path).extension().and_then(|e| e.to_str()) {
            Some("csv") | Some("tsv") | Some("txt") => Self::csv(path),
            Some("parquet") | Some("pq") => Self::parquet(path),
            other => bail!("unsupported file extension: {other:?}"),
        }
    }

    pub fn table_name(&self) -> &str {
        &self.table
    }

    fn read_csv(&self) -> Result<RecordBatch> {
        let format = Format::default().with_header(true);
        let (schema, _) = format.infer_schema(BufReader::new(File::open(&self.path)?), Some(1000))?;
        let schema = Arc::new(schema);
        let reader = ReaderBuilder::new(schema.clone())
            .with_header(true)
            .build(File::open(&self.path)?)?;
        let mut batches = Vec::new();
        for b in reader {
            batches.push(b?);
        }
        Ok(concat_batches(&schema, &batches)?)
    }

    fn read_parquet(&self) -> Result<RecordBatch> {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&self.path)?)?;
        let schema = builder.schema().clone();
        let reader = builder.build()?;
        let mut batches = Vec::new();
        for b in reader {
            batches.push(b?);
        }
        Ok(concat_batches(&schema, &batches)?)
    }
}

impl Connector for FileConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        Ok(vec![self.table.clone()])
    }

    fn scan(&self, table: &str) -> Result<RecordBatch> {
        if table != self.table {
            bail!("file connector exposes only table {:?}, got {table:?}", self.table);
        }
        match self.kind {
            Kind::Csv => self.read_csv(),
            Kind::Parquet => self.read_parquet(),
        }
    }
}
