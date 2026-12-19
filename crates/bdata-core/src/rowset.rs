//! Source-agnostic row building.
//!
//! Connectors convert their native cells into [`Value`] and declare a
//! column [`LType`]; this module turns that into an Arrow `RecordBatch`.
//! All the per-type Arrow plumbing lives here, so **adding support for a
//! new column type is a one-file change**:
//!
//! 1. add a variant to [`Value`] (if the type carries new data),
//! 2. add a variant to [`LType`] and map it in [`LType::arrow`],
//! 3. add the matching arm to [`ColBuilder`] (`new`, `push`, `finish`).
//!
//! No connector needs rewriting: each just emits the new `Value`/`LType`
//! where its source has that type, and everything else keeps working.

use std::sync::Arc;

use anyhow::Result;
use datafusion::arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder,
    Int64Builder, ListBuilder, StringBuilder, Time64MicrosecondBuilder,
    TimestampMicrosecondBuilder,
};

/// Precision for the logical Decimal type (Arrow Decimal128). The scale is
/// per column: `LType::Decimal(scale)`. A `Value::Decimal` holds the value
/// already scaled by 10^scale. `DECIMAL_SCALE` is the default scale used
/// where a source doesn't declare one (e.g. PostgreSQL `numeric`).
pub const DECIMAL_PRECISION: u8 = 38;
pub const DECIMAL_SCALE: i8 = 10;
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;

/// A single source-agnostic cell value.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Int(i64),
    Float(f64),
    Text(String),
    Bool(bool),
    /// Days since the Unix epoch (Arrow Date32).
    Date(i32),
    /// Microseconds since the Unix epoch (Arrow Timestamp, UTC-naive).
    Timestamp(i64),
    /// Raw bytes (Arrow Binary) — BLOB/bytea.
    Bytes(Vec<u8>),
    /// Microseconds since midnight (Arrow Time64).
    Time(i64),
    /// Fixed-point value, already scaled by the column's declared scale
    /// (Arrow Decimal128).
    Decimal(i128),
    /// A list of text elements (Arrow List<Utf8>) — array columns.
    List(Vec<String>),
}

/// A logical column type. Maps to exactly one Arrow `DataType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LType {
    Int,
    Float,
    Text,
    Bool,
    Date,
    Timestamp,
    Binary,
    Time,
    /// Fixed-point decimal with a per-column scale (precision is 38).
    Decimal(i8),
    /// Array column, stored as Arrow List<Utf8>.
    List,
}

impl LType {
    pub fn arrow(self) -> DataType {
        match self {
            LType::Int => DataType::Int64,
            LType::Float => DataType::Float64,
            LType::Text => DataType::Utf8,
            LType::Bool => DataType::Boolean,
            LType::Date => DataType::Date32,
            LType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            LType::Binary => DataType::Binary,
            LType::Time => DataType::Time64(TimeUnit::Microsecond),
            LType::Decimal(scale) => DataType::Decimal128(DECIMAL_PRECISION, scale),
            LType::List => DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        }
    }
}

enum ColBuilder {
    Int(Int64Builder),
    Float(Float64Builder),
    Text(StringBuilder),
    Bool(BooleanBuilder),
    Date(Date32Builder),
    Ts(TimestampMicrosecondBuilder),
    Bin(BinaryBuilder),
    Time(Time64MicrosecondBuilder),
    Dec(Decimal128Builder),
    List(ListBuilder<StringBuilder>),
}

impl ColBuilder {
    fn new(t: LType) -> Self {
        match t {
            LType::Int => ColBuilder::Int(Int64Builder::new()),
            LType::Float => ColBuilder::Float(Float64Builder::new()),
            LType::Text => ColBuilder::Text(StringBuilder::new()),
            LType::Bool => ColBuilder::Bool(BooleanBuilder::new()),
            LType::Date => ColBuilder::Date(Date32Builder::new()),
            LType::Timestamp => ColBuilder::Ts(TimestampMicrosecondBuilder::new()),
            LType::Binary => ColBuilder::Bin(BinaryBuilder::new()),
            LType::Time => ColBuilder::Time(Time64MicrosecondBuilder::new()),
            LType::Decimal(scale) => ColBuilder::Dec(
                Decimal128Builder::new()
                    .with_precision_and_scale(DECIMAL_PRECISION, scale)
                    .expect("valid decimal precision/scale"),
            ),
            LType::List => ColBuilder::List(ListBuilder::new(StringBuilder::new())),
        }
    }

    /// Push a value, coercing across compatible kinds; anything that
    /// doesn't fit becomes NULL (never a hard error).
    fn push(&mut self, v: Value) {
        match self {
            ColBuilder::Int(b) => match v {
                Value::Int(x) => b.append_value(x),
                Value::Float(x) => b.append_value(x as i64),
                Value::Bool(x) => b.append_value(x as i64),
                Value::Text(s) => match s.parse() { Ok(x) => b.append_value(x), Err(_) => b.append_null() },
                _ => b.append_null(),
            },
            ColBuilder::Float(b) => match v {
                Value::Float(x) => b.append_value(x),
                Value::Int(x) => b.append_value(x as f64),
                Value::Text(s) => match s.parse() { Ok(x) => b.append_value(x), Err(_) => b.append_null() },
                _ => b.append_null(),
            },
            ColBuilder::Text(b) => match v {
                Value::Text(s) => b.append_value(s),
                Value::Int(x) => b.append_value(x.to_string()),
                Value::Float(x) => b.append_value(x.to_string()),
                Value::Bool(x) => b.append_value(x.to_string()),
                Value::Date(d) => b.append_value(d.to_string()),
                Value::Timestamp(t) => b.append_value(t.to_string()),
                Value::Bytes(bytes) => b.append_value(String::from_utf8_lossy(&bytes)),
                Value::Time(t) => b.append_value(t.to_string()),
                Value::Decimal(x) => b.append_value((x as f64 / 1e10).to_string()),
                Value::List(items) => b.append_value(items.join(", ")),
                Value::Null => b.append_null(),
            },
            ColBuilder::Bool(b) => match v {
                Value::Bool(x) => b.append_value(x),
                Value::Int(x) => b.append_value(x != 0),
                _ => b.append_null(),
            },
            ColBuilder::Date(b) => match v {
                Value::Date(d) => b.append_value(d),
                Value::Int(x) => b.append_value(x as i32),
                _ => b.append_null(),
            },
            ColBuilder::Ts(b) => match v {
                Value::Timestamp(t) => b.append_value(t),
                Value::Int(x) => b.append_value(x),
                _ => b.append_null(),
            },
            ColBuilder::Bin(b) => match v {
                Value::Bytes(bytes) => b.append_value(&bytes),
                Value::Text(s) => b.append_value(s.as_bytes()),
                _ => b.append_null(),
            },
            ColBuilder::Time(b) => match v {
                Value::Time(t) => b.append_value(t),
                Value::Int(x) => b.append_value(x),
                _ => b.append_null(),
            },
            ColBuilder::Dec(b) => match v {
                Value::Decimal(x) => b.append_value(x),
                Value::Int(n) => b.append_value(n as i128 * 10i128.pow(DECIMAL_SCALE as u32)),
                _ => b.append_null(),
            },
            ColBuilder::List(b) => match v {
                Value::List(items) => {
                    for s in items {
                        b.values().append_value(s);
                    }
                    b.append(true);
                }
                Value::Text(s) => {
                    b.values().append_value(s);
                    b.append(true);
                }
                _ => b.append(false),
            },
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            ColBuilder::Int(b) => Arc::new(b.finish()),
            ColBuilder::Float(b) => Arc::new(b.finish()),
            ColBuilder::Text(b) => Arc::new(b.finish()),
            ColBuilder::Bool(b) => Arc::new(b.finish()),
            ColBuilder::Date(b) => Arc::new(b.finish()),
            ColBuilder::Ts(b) => Arc::new(b.finish()),
            ColBuilder::Bin(b) => Arc::new(b.finish()),
            ColBuilder::Time(b) => Arc::new(b.finish()),
            ColBuilder::Dec(b) => Arc::new(b.finish()),
            ColBuilder::List(b) => Arc::new(b.finish()),
        }
    }
}

/// Accumulates rows for a fixed `(name, type)` schema, then produces a
/// single Arrow `RecordBatch`.
pub struct TableBuilder {
    names: Vec<String>,
    types: Vec<LType>,
    cols: Vec<ColBuilder>,
}

impl TableBuilder {
    pub fn new(schema: &[(String, LType)]) -> Self {
        Self {
            names: schema.iter().map(|(n, _)| n.clone()).collect(),
            types: schema.iter().map(|(_, t)| *t).collect(),
            cols: schema.iter().map(|(_, t)| ColBuilder::new(*t)).collect(),
        }
    }

    pub fn ncols(&self) -> usize {
        self.cols.len()
    }

    /// Push one value into a given column.
    pub fn push_cell(&mut self, col: usize, v: Value) {
        self.cols[col].push(v);
    }

    /// Push a full row (values in column order; missing trailing cells
    /// are left untouched — pad with `Value::Null` to be explicit).
    pub fn push_row<I: IntoIterator<Item = Value>>(&mut self, row: I) {
        for (i, v) in row.into_iter().enumerate() {
            if i < self.cols.len() {
                self.cols[i].push(v);
            }
        }
    }

    pub fn finish(mut self) -> Result<RecordBatch> {
        let fields: Vec<Field> = self
            .names
            .iter()
            .zip(self.types.iter())
            .map(|(n, t)| Field::new(n, t.arrow(), true))
            .collect();
        let arrays: Vec<ArrayRef> = self.cols.iter_mut().map(|c| c.finish()).collect();
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
    }
}
