//! A DataFusion `TableProvider` that pushes projection and filters down
//! to a `Connector`'s source, materialising only the reduced result.
//!
//! Filters are reported as **Inexact**, so DataFusion always re-applies
//! them on top: pushdown is a pure optimisation and never affects
//! correctness, even when a connector ignores the hints or we translate
//! only part of a predicate.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::scalar::ScalarValue;

use crate::connectors::Connector;

pub struct ConnectorTable {
    conn: Arc<dyn Connector>,
    table: String,
    schema: SchemaRef,
}

impl ConnectorTable {
    pub fn new(conn: Arc<dyn Connector>, table: String, schema: SchemaRef) -> Self {
        Self { conn, table, schema }
    }
}

impl std::fmt::Debug for ConnectorTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorTable")
            .field("connector", &self.conn.name())
            .field("table", &self.table)
            .finish()
    }
}

fn scalar_to_sql(v: &ScalarValue) -> Option<String> {
    use ScalarValue::*;
    Some(match v {
        Int8(Some(x)) => x.to_string(),
        Int16(Some(x)) => x.to_string(),
        Int32(Some(x)) => x.to_string(),
        Int64(Some(x)) => x.to_string(),
        UInt8(Some(x)) => x.to_string(),
        UInt16(Some(x)) => x.to_string(),
        UInt32(Some(x)) => x.to_string(),
        UInt64(Some(x)) => x.to_string(),
        Float32(Some(x)) => x.to_string(),
        Float64(Some(x)) => x.to_string(),
        Utf8(Some(s)) | LargeUtf8(Some(s)) => format!("'{}'", s.replace('\'', "''")),
        Boolean(Some(b)) => if *b { "TRUE".into() } else { "FALSE".into() },
        _ => return None,
    })
}

/// Translate a DataFusion filter expression into an SQL fragment, or
/// None if we can't safely push it (DataFusion then applies it itself).
fn expr_to_sql(e: &Expr) -> Option<String> {
    match e {
        Expr::Column(c) => Some(format!("\"{}\"", c.name)),
        Expr::Literal(v, ..) => scalar_to_sql(v),
        Expr::BinaryExpr(b) => {
            let l = expr_to_sql(&b.left)?;
            let r = expr_to_sql(&b.right)?;
            let op = match b.op {
                Operator::Eq => "=",
                Operator::NotEq => "<>",
                Operator::Lt => "<",
                Operator::LtEq => "<=",
                Operator::Gt => ">",
                Operator::GtEq => ">=",
                Operator::And => "AND",
                Operator::Or => "OR",
                _ => return None,
            };
            Some(format!("({l} {op} {r})"))
        }
        Expr::Not(e) => Some(format!("(NOT {})", expr_to_sql(e)?)),
        Expr::IsNull(e) => Some(format!("({} IS NULL)", expr_to_sql(e)?)),
        Expr::IsNotNull(e) => Some(format!("({} IS NOT NULL)", expr_to_sql(e)?)),
        Expr::Between(b) => {
            let e = expr_to_sql(&b.expr)?;
            let lo = expr_to_sql(&b.low)?;
            let hi = expr_to_sql(&b.high)?;
            let op = if b.negated { "NOT BETWEEN" } else { "BETWEEN" };
            Some(format!("({e} {op} {lo} AND {hi})"))
        }
        Expr::InList(l) => {
            let e = expr_to_sql(&l.expr)?;
            let items = l.list.iter().map(expr_to_sql).collect::<Option<Vec<String>>>()?;
            let op = if l.negated { "NOT IN" } else { "IN" };
            Some(format!("({e} {op} ({}))", items.join(", ")))
        }
        Expr::Like(lk) => {
            // Skip ILIKE / custom escape: dialects differ, DataFusion re-applies.
            if lk.case_insensitive || lk.escape_char.is_some() {
                return None;
            }
            let e = expr_to_sql(&lk.expr)?;
            let p = expr_to_sql(&lk.pattern)?;
            let op = if lk.negated { "NOT LIKE" } else { "LIKE" };
            Some(format!("({e} {op} {p})"))
        }
        _ => None,
    }
}

#[async_trait]
impl TableProvider for ConnectorTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters.iter().map(|_| TableProviderFilterPushDown::Inexact).collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let names: Option<Vec<String>> = projection
            .map(|idx| idx.iter().map(|&i| self.schema.field(i).name().clone()).collect());
        let sql_filters: Vec<String> = filters.iter().filter_map(expr_to_sql).collect();

        // Connectors are synchronous (and some, like Postgres, spin their
        // own runtime), so run the scan on a blocking thread rather than
        // on the async executor that drives this query.
        let conn = self.conn.clone();
        let table = self.table.clone();
        let batch = tokio::task::spawn_blocking(move || {
            conn.scan_opts(&table, names.as_deref(), &sql_filters, limit)
        })
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .map_err(|e| DataFusionError::External(e.into()))?;

        // Project to exactly the requested columns, in order, so the
        // plan's schema matches whatever the connector returned.
        let batch = if let Some(idx) = projection {
            let want: DFResult<Vec<usize>> = idx
                .iter()
                .map(|&i| {
                    let n = self.schema.field(i).name();
                    batch
                        .schema()
                        .index_of(n)
                        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
                })
                .collect();
            batch
                .project(&want?)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?
        } else {
            batch
        };

        let mem = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
        mem.scan(state, None, &[], limit).await
    }
}
