//! Built-in PostgreSQL connector.
//!
//! Reads a table into an Arrow `RecordBatch`, mapping common Postgres
//! types to Arrow (int2/4/8 → Int64, float4/8 → Float64, bool →
//! Boolean, text-like → Utf8). Unknown types fall back to Utf8/null.

use std::sync::Arc;

use anyhow::{bail, Result};
use datafusion::arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use postgres::types::Type;
use postgres::{Client, NoTls};

use super::Connector;

#[derive(Clone, Copy)]
enum RK {
    I16,
    I32,
    I64,
    F32,
    F64,
    Bool,
    Text,
}

fn kind_of(ty: &Type) -> RK {
    if ty == &Type::INT2 {
        RK::I16
    } else if ty == &Type::INT4 {
        RK::I32
    } else if ty == &Type::INT8 {
        RK::I64
    } else if ty == &Type::FLOAT4 {
        RK::F32
    } else if ty == &Type::FLOAT8 {
        RK::F64
    } else if ty == &Type::BOOL {
        RK::Bool
    } else {
        RK::Text
    }
}

pub struct PostgresConnector {
    name: String,
    conninfo: String,
}

impl PostgresConnector {
    /// `conninfo` is a libpq connection string, e.g.
    /// `"host=localhost port=5432 user=app dbname=mydb"`.
    pub fn new(conninfo: &str) -> Self {
        Self {
            name: "postgres".into(),
            conninfo: conninfo.into(),
        }
    }

    fn client(&self) -> Result<Client> {
        Ok(Client::connect(&self.conninfo, NoTls)?)
    }
}

enum B {
    I(Int64Builder),
    F(Float64Builder),
    Bl(BooleanBuilder),
    S(StringBuilder),
}

impl Connector for PostgresConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let mut c = self.client()?;
        let rows = c.query(
            "SELECT table_name FROM information_schema.tables \
             WHERE table_schema = 'public' ORDER BY table_name",
            &[],
        )?;
        Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
    }

    fn scan(&self, table: &str) -> Result<RecordBatch> {
        let mut c = self.client()?;
        let stmt = c.prepare(&format!("SELECT * FROM \"{table}\""))?;
        let cols: Vec<(String, RK)> = stmt
            .columns()
            .iter()
            .map(|col| (col.name().to_string(), kind_of(col.type_())))
            .collect();
        let rows = c.query(&stmt, &[])?;

        let mut builders: Vec<B> = cols
            .iter()
            .map(|(_, k)| match k {
                RK::I16 | RK::I32 | RK::I64 => B::I(Int64Builder::new()),
                RK::F32 | RK::F64 => B::F(Float64Builder::new()),
                RK::Bool => B::Bl(BooleanBuilder::new()),
                RK::Text => B::S(StringBuilder::new()),
            })
            .collect();

        for row in &rows {
            for (i, (_, k)) in cols.iter().enumerate() {
                match (&mut builders[i], *k) {
                    (B::I(b), RK::I16) => match row.try_get::<_, Option<i16>>(i)? {
                        Some(x) => b.append_value(x as i64),
                        None => b.append_null(),
                    },
                    (B::I(b), RK::I32) => match row.try_get::<_, Option<i32>>(i)? {
                        Some(x) => b.append_value(x as i64),
                        None => b.append_null(),
                    },
                    (B::I(b), RK::I64) => match row.try_get::<_, Option<i64>>(i)? {
                        Some(x) => b.append_value(x),
                        None => b.append_null(),
                    },
                    (B::F(b), RK::F32) => match row.try_get::<_, Option<f32>>(i)? {
                        Some(x) => b.append_value(x as f64),
                        None => b.append_null(),
                    },
                    (B::F(b), RK::F64) => match row.try_get::<_, Option<f64>>(i)? {
                        Some(x) => b.append_value(x),
                        None => b.append_null(),
                    },
                    (B::Bl(b), RK::Bool) => match row.try_get::<_, Option<bool>>(i)? {
                        Some(x) => b.append_value(x),
                        None => b.append_null(),
                    },
                    (B::S(b), _) => match row.try_get::<_, Option<String>>(i) {
                        Ok(Some(x)) => b.append_value(x),
                        _ => b.append_null(),
                    },
                    _ => bail!("internal: builder/kind mismatch"),
                }
            }
        }

        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(cols.len());
        let mut fields: Vec<Field> = Vec::with_capacity(cols.len());
        for ((name, _), builder) in cols.iter().zip(builders.iter_mut()) {
            let (arr, dt): (ArrayRef, DataType) = match builder {
                B::I(b) => (Arc::new(b.finish()), DataType::Int64),
                B::F(b) => (Arc::new(b.finish()), DataType::Float64),
                B::Bl(b) => (Arc::new(b.finish()), DataType::Boolean),
                B::S(b) => (Arc::new(b.finish()), DataType::Utf8),
            };
            arrays.push(arr);
            fields.push(Field::new(name, dt, true));
        }
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
    }
}
