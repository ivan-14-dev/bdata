//! Built-in PostgreSQL connector, with projection / filter / limit
//! pushdown. Row building goes through the shared [`crate::rowset`].

use anyhow::Result;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Timelike, Utc};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use postgres::types::Type;
use postgres::{Client, NoTls};
use rust_decimal::Decimal;

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value};

#[derive(Clone, Copy)]
enum RK { I16, I32, I64, F32, F64, Bool, Date, Ts, TsTz, Numeric, Time, Bytea, Uuid, Json, Text }

fn kind_of(ty: &Type) -> RK {
    if ty == &Type::INT2 { RK::I16 }
    else if ty == &Type::INT4 { RK::I32 }
    else if ty == &Type::INT8 { RK::I64 }
    else if ty == &Type::FLOAT4 { RK::F32 }
    else if ty == &Type::FLOAT8 { RK::F64 }
    else if ty == &Type::BOOL { RK::Bool }
    else if ty == &Type::DATE { RK::Date }
    else if ty == &Type::TIMESTAMP { RK::Ts }
    else if ty == &Type::TIMESTAMPTZ { RK::TsTz }
    else if ty == &Type::NUMERIC { RK::Numeric }
    else if ty == &Type::TIME { RK::Time }
    else if ty == &Type::BYTEA { RK::Bytea }
    else if ty == &Type::UUID { RK::Uuid }
    else if ty == &Type::JSON || ty == &Type::JSONB { RK::Json }
    else { RK::Text }
}

fn ltype(rk: RK) -> LType {
    match rk {
        RK::I16 | RK::I32 | RK::I64 => LType::Int,
        RK::F32 | RK::F64 => LType::Float,
        RK::Numeric => LType::Decimal(crate::rowset::DECIMAL_SCALE),
        RK::Bool => LType::Bool,
        RK::Date => LType::Date,
        RK::Ts | RK::TsTz => LType::Timestamp,
        RK::Time => LType::Time,
        RK::Bytea => LType::Binary,
        RK::Uuid | RK::Json | RK::Text => LType::Text,
    }
}

pub struct PostgresConnector {
    name: String,
    conninfo: String,
}

impl PostgresConnector {
    pub fn new(conninfo: &str) -> Self {
        Self { name: "postgres".into(), conninfo: conninfo.into() }
    }

    fn client(&self) -> Result<Client> {
        Ok(Client::connect(&self.conninfo, NoTls)?)
    }

    fn run(&self, sql: &str) -> Result<RecordBatch> {
        let mut c = self.client()?;
        let stmt = c.prepare(sql)?;
        let rks: Vec<RK> = stmt.columns().iter().map(|col| kind_of(col.type_())).collect();
        let schema: Vec<(String, LType)> = stmt
            .columns()
            .iter()
            .zip(rks.iter())
            .map(|(col, rk)| (col.name().to_string(), ltype(*rk)))
            .collect();
        let rows = c.query(&stmt, &[])?;

        let mut builder = TableBuilder::new(&schema);
        for row in &rows {
            for (i, rk) in rks.iter().enumerate() {
                let v = match rk {
                    RK::I16 => row.try_get::<_, Option<i16>>(i)?.map(|x| Value::Int(x as i64)).unwrap_or(Value::Null),
                    RK::I32 => row.try_get::<_, Option<i32>>(i)?.map(|x| Value::Int(x as i64)).unwrap_or(Value::Null),
                    RK::I64 => row.try_get::<_, Option<i64>>(i)?.map(Value::Int).unwrap_or(Value::Null),
                    RK::F32 => row.try_get::<_, Option<f32>>(i)?.map(|x| Value::Float(x as f64)).unwrap_or(Value::Null),
                    RK::F64 => row.try_get::<_, Option<f64>>(i)?.map(Value::Float).unwrap_or(Value::Null),
                    RK::Bool => row.try_get::<_, Option<bool>>(i)?.map(Value::Bool).unwrap_or(Value::Null),
                    RK::Date => match row.try_get::<_, Option<NaiveDate>>(i)? {
                        Some(d) => {
                            let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
                            Value::Date((d - epoch).num_days() as i32)
                        }
                        None => Value::Null,
                    },
                    RK::Ts => row.try_get::<_, Option<NaiveDateTime>>(i)?.map(|dt| Value::Timestamp(dt.and_utc().timestamp_micros())).unwrap_or(Value::Null),
                    RK::TsTz => row.try_get::<_, Option<DateTime<Utc>>>(i)?.map(|dt| Value::Timestamp(dt.timestamp_micros())).unwrap_or(Value::Null),
                    RK::Numeric => match row.try_get::<_, Option<Decimal>>(i)? {
                        // scale the value to a fixed 10 decimals as an i128
                        // (Arrow Decimal128), preserving precision losslessly
                        // up to scale 10; deeper scales are truncated.
                        Some(n) => {
                            let diff = crate::rowset::DECIMAL_SCALE as i32 - n.scale() as i32;
                            let m = n.mantissa();
                            let scaled = if diff >= 0 {
                                m.checked_mul(10i128.pow(diff as u32))
                            } else {
                                Some(m / 10i128.pow((-diff) as u32))
                            };
                            scaled.map(Value::Decimal).unwrap_or(Value::Null)
                        }
                        None => Value::Null,
                    },
                    RK::Time => match row.try_get::<_, Option<NaiveTime>>(i)? {
                        Some(t) => Value::Time(
                            t.num_seconds_from_midnight() as i64 * 1_000_000
                                + (t.nanosecond() as i64) / 1_000,
                        ),
                        None => Value::Null,
                    },
                    RK::Bytea => row.try_get::<_, Option<Vec<u8>>>(i)?.map(Value::Bytes).unwrap_or(Value::Null),
                    RK::Uuid => match row.try_get::<_, Option<uuid::Uuid>>(i) { Ok(Some(u)) => Value::Text(u.to_string()), _ => Value::Null },
                    RK::Json => match row.try_get::<_, Option<serde_json::Value>>(i) { Ok(Some(j)) => Value::Text(j.to_string()), _ => Value::Null },
                    RK::Text => match row.try_get::<_, Option<String>>(i) { Ok(Some(s)) => Value::Text(s), _ => Value::Null },
                };
                builder.push_cell(i, v);
            }
        }
        builder.finish()
    }

    fn build_sql(table: &str, projection: Option<&[String]>, filters: &[String], limit: Option<usize>) -> String {
        let sel = match projection {
            Some(p) if !p.is_empty() => p.iter().map(|c| format!("\"{c}\"")).collect::<Vec<_>>().join(", "),
            _ => "*".to_string(),
        };
        let mut sql = format!("SELECT {sel} FROM \"{table}\"");
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" LIMIT {n}");
        }
        sql
    }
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
        self.run(&Self::build_sql(table, None, &[], None))
    }

    fn schema(&self, table: &str) -> Result<SchemaRef> {
        Ok(self.run(&Self::build_sql(table, None, &[], Some(0)))?.schema())
    }

    fn execute(&self, sql: &str) -> Result<u64> {
        let mut c = self.client()?;
        Ok(c.execute(sql, &[])?)
    }

    fn scan_opts(
        &self,
        table: &str,
        projection: Option<&[String]>,
        filters: &[String],
        limit: Option<usize>,
    ) -> Result<RecordBatch> {
        self.run(&Self::build_sql(table, projection, filters, limit))
    }
}
