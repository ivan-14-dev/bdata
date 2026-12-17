//! Built-in file connector: CSV, Parquet, NDJSON and Excel (.xlsx).
//!
//! One file = one logical table, named after the file stem. Reading is
//! synchronous.

use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;

use anyhow::{anyhow, bail, Result};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::csv::reader::Format;
use datafusion::arrow::csv::ReaderBuilder as CsvReaderBuilder;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::json::reader::{infer_json_schema_from_seekable, ReaderBuilder as JsonReaderBuilder};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value};

#[derive(Clone, Copy)]
enum Kind {
    Csv,
    Parquet,
    Json,
    Excel,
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
    fn with(path: &str, kind: Kind) -> Result<Self> {
        Ok(Self { name: "file".into(), path: path.into(), table: stem(path)?, kind })
    }
    pub fn csv(path: &str) -> Result<Self> { Self::with(path, Kind::Csv) }
    pub fn parquet(path: &str) -> Result<Self> { Self::with(path, Kind::Parquet) }
    pub fn json(path: &str) -> Result<Self> { Self::with(path, Kind::Json) }
    pub fn excel(path: &str) -> Result<Self> { Self::with(path, Kind::Excel) }

    /// Pick the format from the file extension.
    pub fn open(path: &str) -> Result<Self> {
        match Path::new(path).extension().and_then(|e| e.to_str()).map(|e| e.to_lowercase()).as_deref() {
            Some("csv") | Some("tsv") | Some("txt") => Self::csv(path),
            Some("parquet") | Some("pq") => Self::parquet(path),
            Some("json") | Some("ndjson") | Some("jsonl") => Self::json(path),
            Some("xlsx") | Some("xlsm") => Self::excel(path),
            other => bail!("unsupported file extension: {other:?}"),
        }
    }

    pub fn table_name(&self) -> &str { &self.table }

    fn read_csv(&self) -> Result<RecordBatch> {
        let format = Format::default().with_header(true);
        let (schema, _) = format.infer_schema(BufReader::new(File::open(&self.path)?), Some(1000))?;
        let schema = Arc::new(schema);
        let reader = CsvReaderBuilder::new(schema.clone())
            .with_header(true)
            .build(File::open(&self.path)?)?;
        collect(reader, &schema)
    }

    fn read_parquet(&self) -> Result<RecordBatch> {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&self.path)?)?;
        let schema = builder.schema().clone();
        collect(builder.build()?, &schema)
    }

    fn read_json(&self) -> Result<RecordBatch> {
        // NDJSON (one JSON object per line).
        let (schema, _) = infer_json_schema_from_seekable(BufReader::new(File::open(&self.path)?), None)?;
        let schema = Arc::new(schema);
        let reader = JsonReaderBuilder::new(schema.clone()).build(BufReader::new(File::open(&self.path)?))?;
        collect(reader, &schema)
    }

    fn read_excel(&self) -> Result<RecordBatch> {
        use calamine::{open_workbook_auto, Data, Reader};
        let mut wb = open_workbook_auto(&self.path)?;
        let sheet = wb
            .sheet_names()
            .first()
            .cloned()
            .ok_or_else(|| anyhow!("no sheet in {}", self.path))?;
        let range = wb.worksheet_range(&sheet)?;
        let mut rows = range.rows();
        let header: Vec<String> = match rows.next() {
            Some(r) => r.iter().enumerate().map(|(i, c)| match c {
                Data::String(s) => s.clone(),
                Data::Empty => format!("col{i}"),
                other => other.to_string(),
            }).collect(),
            None => bail!("empty sheet"),
        };
        let data: Vec<&[Data]> = rows.collect();

        // Infer a column kind: Int if all int/empty, Float if any float, else Text.
        #[derive(Clone, Copy)]
        enum K { Int, Float, Text }
        let ncol = header.len();
        let mut kinds = vec![K::Int; ncol];
        for row in &data {
            for i in 0..ncol {
                match row.get(i) {
                    Some(Data::Int(_)) => {}
                    Some(Data::Float(_)) => { if matches!(kinds[i], K::Int) { kinds[i] = K::Float; } }
                    Some(Data::Empty) | None => {}
                    _ => kinds[i] = K::Text,
                }
            }
        }
        let schema: Vec<(String, LType)> = header
            .iter()
            .zip(kinds.iter())
            .map(|(h, k)| {
                let t = match k { K::Int => LType::Int, K::Float => LType::Float, K::Text => LType::Text };
                (h.clone(), t)
            })
            .collect();
        let mut builder = TableBuilder::new(&schema);
        for row in &data {
            for i in 0..ncol {
                let v = match row.get(i).unwrap_or(&Data::Empty) {
                    Data::Int(x) => Value::Int(*x),
                    Data::Float(x) => Value::Float(*x),
                    Data::Bool(x) => Value::Bool(*x),
                    Data::String(s) => Value::Text(s.clone()),
                    Data::Empty => Value::Null,
                    other => Value::Text(other.to_string()),
                };
                builder.push_cell(i, v);
            }
        }
        builder.finish()
    }
}

fn collect<I>(reader: I, schema: &Arc<Schema>) -> Result<RecordBatch>
where
    I: Iterator<Item = std::result::Result<RecordBatch, datafusion::arrow::error::ArrowError>>,
{
    let mut batches = Vec::new();
    for b in reader {
        batches.push(b?);
    }
    Ok(concat_batches(schema, &batches)?)
}

impl Connector for FileConnector {
    fn name(&self) -> &str { &self.name }

    fn list_tables(&self) -> Result<Vec<String>> { Ok(vec![self.table.clone()]) }

    fn scan(&self, table: &str) -> Result<RecordBatch> {
        if table != self.table {
            bail!("file connector exposes only table {:?}, got {table:?}", self.table);
        }
        match self.kind {
            Kind::Csv => self.read_csv(),
            Kind::Parquet => self.read_parquet(),
            Kind::Json => self.read_json(),
            Kind::Excel => self.read_excel(),
        }
    }
}
