//! Cassandra / ScyllaDB connector (`scylla`, async CQL driver, pure Rust).
//!
//! The driver is async (tokio + CQL over TCP); each operation builds a
//! short-lived runtime and a fresh `Session`, mirroring the async
//! open-per-call pattern of the other SQL connectors.
//!
//! CQL units are converted to BDATA values as follows: `timestamp` is
//! milliseconds since the epoch (→ microseconds), `date` is days since
//! the epoch minus 2^31 (→ Arrow Date32 days), and `time` is nanoseconds
//! since midnight (→ microseconds).

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context, Result};

use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;

use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::frame::response::result::{ColumnType, NativeType};
use scylla::value::{CqlValue, Row};

use super::Connector;
use crate::rowset::{LType, TableBuilder, Value};

pub struct CassandraConnector {
    name: String,
    contact_points: Vec<String>,
    port: u16,
    keyspace: String,
    user: Option<String>,
    password: Option<String>,
}

impl CassandraConnector {
    pub fn open(conninfo: &str) -> Result<Self> {
        let f = parse_conninfo(conninfo)?;
        let contact_points = f
            .get("contact_points")
            .or_else(|| f.get("hosts"))
            .context("cassandra conninfo missing 'contact_points'")?
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>();
        let port = f.get("port").and_then(|p| p.parse().ok()).unwrap_or(9042);
        let keyspace = f
            .get("keyspace")
            .or_else(|| f.get("ks"))
            .context("cassandra conninfo missing 'keyspace'")?
            .trim()
            .to_string();
        let user = f.get("user").or_else(|| f.get("username")).cloned();
        let password = f.get("password").cloned();

        let conn = Self {
            name: "cassandra".to_string(),
            contact_points,
            port,
            keyspace,
            user,
            password,
        };
        let rt = rt()?;
        rt.block_on(conn.connect()).context("probing cassandra")?;
        Ok(conn)
    }

    async fn connect(&self) -> Result<Session> {
        use std::net::{SocketAddr, ToSocketAddrs};
        let mut addrs: Vec<SocketAddr> = Vec::new();
        for cp in &self.contact_points {
            let (host, port) = match cp.rsplit_once(':') {
                Some((h, p)) => (h, p.parse::<u16>().unwrap_or(self.port)),
                None => (cp.as_str(), self.port),
            };
            let addr = (host, port)
                .to_socket_addrs()
                .context("resolving cassandra contact point")?
                .next()
                .context("no address for cassandra contact point")?;
            addrs.push(addr);
        }
        let mut builder = SessionBuilder::new().known_nodes_addr(addrs.into_iter());
        if let (Some(user), Some(pass)) = (&self.user, &self.password) {
            builder = builder.user(user.clone(), pass.clone());
        }
        builder = builder.use_keyspace(self.keyspace.clone(), false);
        builder.build().await.context("connecting to cassandra")
    }

    fn qualify(&self, table: &str) -> String {
        format!("{}.{}", quote_ident(&self.keyspace), quote_ident(table))
    }

    async fn fetch_batch(&self, sql: &str) -> Result<RecordBatch> {
        let session = self.connect().await?;
        let qr = session
            .query_unpaged(sql, ())
            .await
            .with_context(|| format!("cassandra query failed: {sql}"))?;
        let rr = qr.into_rows_result().context("cassandra result is not rows")?;
        let cols: Vec<(String, LType)> = rr
            .column_specs()
            .iter()
            .map(|s| (s.name().to_string(), cql_column_ltype(s.typ())))
            .collect();
        let mut builder = TableBuilder::new(&cols);
        let mut iter = rr.rows::<Row>().context("cassandra row iterator")?;
        while let Some(res) = iter.next() {
            let row = res.context("cassandra deserialize row")?;
            for i in 0..cols.len() {
                let v = row.columns.get(i).and_then(|c| c.clone());
                builder.push_cell(i, value_for_ltype(cols[i].1, v));
            }
        }
        builder.finish()
    }

    async fn fetch_schema(&self, sql: &str) -> Result<SchemaRef> {
        let session = self.connect().await?;
        let qr = session
            .query_unpaged(sql, ())
            .await
            .with_context(|| format!("cassandra schema query failed: {sql}"))?;
        let rr = qr.into_rows_result().context("cassandra schema result is not rows")?;
        let mut fields = Vec::new();
        for spec in rr.column_specs().iter() {
            fields.push(Field::new(
                spec.name().to_string(),
                cql_column_ltype(spec.typ()).arrow(),
                true,
            ));
        }
        Ok(Arc::new(Schema::new(fields)))
    }

    async fn fetch_table_names(&self) -> Result<Vec<String>> {
        let session = self.connect().await?;
        let sql = format!(
            "SELECT table_name FROM system_schema.tables \
             WHERE keyspace_name = {} ORDER BY table_name",
            sql_string(&self.keyspace)
        );
        let qr = session
            .query_unpaged(sql.as_str(), ())
            .await
            .context("listing cassandra tables")?;
        let rr = qr.into_rows_result().context("cassandra list_tables result")?;
        let mut out = Vec::new();
        let mut iter = rr.rows::<Row>().context("cassandra list_tables iterator")?;
        while let Some(res) = iter.next() {
            let row = res.context("cassandra list_tables row")?;
            if let Some(Some(CqlValue::Text(name))) = row.columns.get(0) {
                if !name.is_empty() {
                    out.push(name.clone());
                }
            }
        }
        Ok(out)
    }
}

impl Connector for CassandraConnector {
    fn name(&self) -> &str {
        &self.name
    }

    fn list_tables(&self) -> Result<Vec<String>> {
        let rt = rt()?;
        rt.block_on(self.fetch_table_names())
    }

    fn scan(&self, table: &str) -> Result<RecordBatch> {
        let sql = format!("SELECT * FROM {}", self.qualify(table));
        let rt = rt()?;
        rt.block_on(self.fetch_batch(&sql))
    }

    fn schema(&self, table: &str) -> Result<SchemaRef> {
        let sql = format!("SELECT * FROM {} LIMIT 1", self.qualify(table));
        let rt = rt()?;
        rt.block_on(self.fetch_schema(&sql))
    }

    fn scan_opts(
        &self,
        table: &str,
        projection: Option<&[String]>,
        _filters: &[String],
        limit: Option<usize>,
    ) -> Result<RecordBatch> {
        let all_sql = format!("SELECT * FROM {} LIMIT 1", self.qualify(table));
        let rt = rt()?;
        rt.block_on(async move {
            let session = self.connect().await?;
            let qr = session
                .query_unpaged(all_sql.as_str(), ())
                .await
                .context("cassandra projection columns")?;
            let rr = qr.into_rows_result().context("cassandra projection result")?;
            let all: Vec<(String, LType)> = rr
                .column_specs()
                .iter()
                .map(|s| (s.name().to_string(), cql_column_ltype(s.typ())))
                .collect();

            let sel_names: Vec<String> = match projection {
                Some(p) => {
                    let mut names = Vec::new();
                    for want in p {
                        if let Some((name, _)) = all.iter().find(|(c, _)| c == want) {
                            names.push(name.clone());
                        }
                    }
                    if names.is_empty() {
                        all.iter().map(|(c, _)| c.clone()).collect()
                    } else {
                        names
                    }
                }
                None => all.iter().map(|(c, _)| c.clone()).collect(),
            };

            let sel = sel_names
                .iter()
                .map(|c| quote_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            let mut sql = format!("SELECT {sel} FROM {}", self.qualify(table));
            if let Some(n) = limit {
                sql += &format!(" LIMIT {n}");
            }
            // CQL WHERE predicates are not freely expressible; the engine
            // re-applies any filters, so scan_opts only projects/limits.
            let qr = session
                .query_unpaged(sql.as_str(), ())
                .await
                .context("cassandra scan_opts query")?;
            let rr = qr.into_rows_result().context("cassandra scan_opts result")?;
            let cols: Vec<(String, LType)> = rr
                .column_specs()
                .iter()
                .map(|s| (s.name().to_string(), cql_column_ltype(s.typ())))
                .collect();
            let mut builder = TableBuilder::new(&cols);
            let mut iter = rr.rows::<Row>().context("cassandra scan_opts iterator")?;
            while let Some(res) = iter.next() {
                let row = res.context("cassandra scan_opts row")?;
                for i in 0..cols.len() {
                    let v = row.columns.get(i).and_then(|c| c.clone());
                    builder.push_cell(i, value_for_ltype(cols[i].1, v));
                }
            }
            builder.finish()
        })
    }

    fn execute(&self, sql: &str) -> Result<u64> {
        let rt = rt()?;
        rt.block_on(async move {
            let session = self.connect().await?;
            session
                .query_unpaged(sql, ())
                .await
                .with_context(|| format!("cassandra execute failed: {sql}"))?;
            Ok(0u64)
        })
    }
}

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn sql_string(s: &str) -> String {
    format!("'{}'", s.replace('"', "'").replace('\'', "''"))
}

fn native_ltype(t: &NativeType) -> LType {
    match t {
        NativeType::Ascii | NativeType::Text => LType::Text,
        NativeType::Boolean => LType::Bool,
        NativeType::Int | NativeType::TinyInt | NativeType::SmallInt | NativeType::BigInt => {
            LType::Int
        }
        NativeType::Float | NativeType::Double => LType::Float,
        NativeType::Date => LType::Date,
        NativeType::Timestamp => LType::Timestamp,
        NativeType::Time => LType::Time,
        NativeType::Blob => LType::Binary,
        _ => LType::Text,
    }
}

fn cql_column_ltype(ct: &ColumnType) -> LType {
    match ct {
        ColumnType::Native(nt) => native_ltype(nt),
        _ => LType::Text,
    }
}

fn value_for_ltype(lt: LType, v: Option<CqlValue>) -> Value {
    let Some(v) = v else { return Value::Null; };
    match lt {
        LType::Text => Value::Text(cql_to_text(&v)),
        LType::Bool => match v {
            CqlValue::Boolean(b) => Value::Bool(b),
            _ => Value::Bool(false),
        },
        LType::Int => match v {
            CqlValue::Int(i) => Value::Int(i as i64),
            CqlValue::TinyInt(i) => Value::Int(i as i64),
            CqlValue::SmallInt(i) => Value::Int(i as i64),
            CqlValue::BigInt(i) => Value::Int(i),
            _ => Value::Int(0),
        },
        LType::Float => match v {
            CqlValue::Float(f) => Value::Float(f as f64),
            CqlValue::Double(d) => Value::Float(d),
            _ => Value::Float(0.0),
        },
        LType::Date => match v {
            CqlValue::Date(d) => Value::Date((d.0 as i64 - (1i64 << 31)) as i32),
            _ => Value::Date(0),
        },
        LType::Timestamp => match v {
            CqlValue::Timestamp(t) => Value::Timestamp(t.0.saturating_mul(1000)),
            _ => Value::Timestamp(0),
        },
        LType::Time => match v {
            CqlValue::Time(t) => Value::Time(t.0 / 1000),
            _ => Value::Time(0),
        },
        LType::Binary => match v {
            CqlValue::Blob(b) => Value::Bytes(b),
            _ => Value::Bytes(Vec::new()),
        },
        LType::Decimal(_) | LType::List => Value::Text(cql_to_text(&v)),
    }
}

fn cql_to_text(v: &CqlValue) -> String {
    match v {
        CqlValue::Text(s) | CqlValue::Ascii(s) => s.clone(),
        CqlValue::Boolean(b) => b.to_string(),
        CqlValue::Int(i) => i.to_string(),
        CqlValue::TinyInt(i) => i.to_string(),
        CqlValue::SmallInt(i) => i.to_string(),
        CqlValue::BigInt(i) => i.to_string(),
        CqlValue::Counter(c) => c.0.to_string(),
        CqlValue::Float(f) => f.to_string(),
        CqlValue::Double(d) => d.to_string(),
        CqlValue::Decimal(d) => cdecimal_to_text(d),
        CqlValue::Varint(n) => bytes_to_i128_be(n.as_signed_bytes_be_slice()).to_string(),
        CqlValue::Date(d) => format_days((d.0 as i64) - (1i64 << 31)),
        CqlValue::Timestamp(t) => format_ms(t.0),
        CqlValue::Time(t) => format_ns(t.0),
        CqlValue::Uuid(u) => u.to_string(),
        CqlValue::Timeuuid(t) => timeuuid_to_text(t),
        CqlValue::Inet(ip) => ip.to_string(),
        CqlValue::Blob(b) => String::from_utf8_lossy(b).into_owned(),
        CqlValue::Duration(d) => format!("{:?}", d),
        CqlValue::List(items) | CqlValue::Set(items) | CqlValue::Vector(items) => {
            let inner: Vec<String> = items.iter().map(cql_to_text).collect();
            format!("[{}]", inner.join(", "))
        }
        CqlValue::Map(pairs) => {
            let inner: Vec<String> = pairs
                .iter()
                .map(|(k, v)| format!("{}: {}", cql_to_text(k), cql_to_text(v)))
                .collect();
            format!("{{{}}}", inner.join(", "))
        }
        CqlValue::Tuple(fields) => {
            let inner: Vec<String> = fields
                .iter()
                .map(|o| o.as_ref().map(cql_to_text).unwrap_or_default())
                .collect();
            format!("({})", inner.join(", "))
        }
        _ => String::new(),
    }
}

fn cdecimal_to_text(d: &scylla::value::CqlDecimal) -> String {
    let (bytes, scale) = d.as_signed_be_bytes_slice_and_exponent();
    let m = bytes_to_i128_be(bytes);
    format_scaled_decimal(m, scale)
}

fn bytes_to_i128_be(bytes: &[u8]) -> i128 {
    if bytes.is_empty() {
        return 0;
    }
    let mut v: i128 = 0;
    for &b in bytes {
        v = (v << 8) | (b as i128);
    }
    let bits = bytes.len() * 8;
    if bytes[0] & 0x80 != 0 && bits < 128 {
        v |= !0i128 << bits;
    }
    v
}

fn format_scaled_decimal(m: i128, scale: i32) -> String {
    let scale = scale.clamp(0, 18) as usize;
    let neg = m < 0;
    let digits = m.unsigned_abs().to_string();
    let body = if scale == 0 {
        digits
    } else if digits.len() <= scale {
        format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
    } else {
        let split = digits.len() - scale;
        format!("{}.{}", &digits[..split], &digits[split..])
    };
    if neg { format!("-{body}") } else { body }
}

fn format_days(days: i64) -> String {
    // ISO-8601 date from days since the Unix epoch.
    let days = days.max(0) as i64;
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

fn format_ms(ms: i64) -> String {
    let secs = ms / 1000;
    let millis = ms % 1000;
    let (y, mo, d) = civil_from_days(secs.div_euclid(86400) as i64);
    let sod = secs.rem_euclid(86400);
    format!("{y:04}-{mo:02}-{d:02}T{:02}:{:02}:{:02}.{millis:03}Z", sod / 3600, (sod % 3600) / 60, sod % 60)
}

fn format_ns(ns: i64) -> String {
    let micros = ns.div_euclid(1000);
    let secs = micros / 1_000_000;
    let micros = micros % 1_000_000;
    let (y, mo, d) = civil_from_days(secs.div_euclid(86400) as i64);
    let sod = secs.rem_euclid(86400);
    format!("{y:04}-{mo:02}-{d:02}T{:02}:{:02}:{:02}.{micros:06}Z", sod / 3600, (sod % 3600) / 60, sod % 60)
}

fn timeuuid_to_text(t: &scylla::value::CqlTimeuuid) -> String {
    // Format the underlying UUID as a canonical string via its u128 fields.
    let hi = t.as_u64_pair().0;
    let lo = t.as_u64_pair().1;
    format!("{hi:016x}{lo:016x}")
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn parse_conninfo(conninfo: &str) -> Result<BTreeMap<String, String>> {
    let mut m: BTreeMap<String, String> = BTreeMap::new();
    let mut last_key: Option<String> = None;
    for tok in conninfo.split([',', ' ', '\t', '\n', '\r']) {
        if tok.is_empty() {
            continue;
        }
        if let Some((k, v)) = tok.split_once('=') {
            let k = k.trim().to_string();
            m.insert(k.clone(), v.trim().to_string());
            last_key = Some(k);
        } else {
            // Continuation of the previous value (e.g. `host1,host2` contact
            // points, whose separator is a comma/space inside the value).
            match &last_key {
                Some(k) => {
                    if let Some(e) = m.get_mut(k) {
                        e.push(',');
                        e.push_str(tok);
                    }
                }
                None => return Err(anyhow::anyhow!("invalid cassandra conninfo entry: {tok}")),
            }
        }
    }
    Ok(m)
}

fn rt() -> Result<tokio::runtime::Runtime> {
    tokio::runtime::Runtime::new().context("creating tokio runtime")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_conninfo_kv() {
        let f = parse_conninfo("contact_points=host1,host2, port=9042, keyspace=app, user=u, password=p").unwrap();
        assert_eq!(f.get("contact_points").unwrap(), "host1,host2");
        assert_eq!(f.get("port").unwrap(), "9042");
        assert_eq!(f.get("keyspace").unwrap(), "app");
        assert_eq!(f.get("user").unwrap(), "u");
        assert_eq!(f.get("password").unwrap(), "p");
    }

    #[test]
    fn cql_units_convert_correctly() {
        // timestamp: millis -> micros
        assert_eq!(value_for_ltype(LType::Timestamp, Some(CqlValue::Timestamp(scylla::value::CqlTimestamp(1000)))), Value::Timestamp(1_000_000));
        // date: days since epoch-2^31 -> days since epoch
        assert_eq!(value_for_ltype(LType::Date, Some(CqlValue::Date(scylla::value::CqlDate((1i64 << 31) as u32)))), Value::Date(0));
        // time: nanos -> micros
        assert_eq!(value_for_ltype(LType::Time, Some(CqlValue::Time(scylla::value::CqlTime(2_000_000_000)))), Value::Time(2_000_000));
    }

    #[test]
    fn decimal_text_formats() {
        let d = scylla::value::CqlDecimal::from_signed_be_bytes_and_exponent(vec![0x1F, 0x45], 2);
        assert_eq!(cdecimal_to_text(&d), "80.05");
    }

    #[test]
    fn column_types_map() {
        assert!(matches!(cql_column_ltype(&ColumnType::Native(NativeType::Text)), LType::Text));
        assert!(matches!(cql_column_ltype(&ColumnType::Native(NativeType::Int)), LType::Int));
        assert!(matches!(cql_column_ltype(&ColumnType::Native(NativeType::Boolean)), LType::Bool));
        assert!(matches!(cql_column_ltype(&ColumnType::Native(NativeType::Timestamp)), LType::Timestamp));
        assert!(matches!(cql_column_ltype(&ColumnType::Native(NativeType::Date)), LType::Date));
        assert!(matches!(cql_column_ltype(&ColumnType::Native(NativeType::Time)), LType::Time));
        assert!(matches!(cql_column_ltype(&ColumnType::Native(NativeType::Blob)), LType::Binary));
        assert!(matches!(cql_column_ltype(&ColumnType::Native(NativeType::Uuid)), LType::Text));
        assert!(matches!(cql_column_ltype(&ColumnType::Native(NativeType::BigInt)), LType::Int));
    }
}