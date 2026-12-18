//! A DataFusion `TableProvider` that pushes projection and filters down
//! to a `Connector`'s source and **streams** the result batch by batch
//! (via `StreamingTableExec`), so large results never materialise fully.
//!
//! Filters are reported as **Inexact**, so DataFusion always re-applies
//! them on top: pushdown is a pure optimisation and never affects
//! correctness.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion::scalar::ScalarValue;
use tokio_stream::wrappers::ReceiverStream;

use crate::connectors::Connector;

fn arrow_err(e: datafusion::arrow::error::ArrowError) -> DataFusionError {
    DataFusionError::ArrowError(Box::new(e), None)
}

/// Keep only the requested columns, in order (by name).
fn project_batch(b: RecordBatch, names: &Option<Vec<String>>) -> anyhow::Result<RecordBatch> {
    match names {
        None => Ok(b),
        Some(ns) => {
            let idx: Vec<usize> = ns
                .iter()
                .map(|n| b.schema().index_of(n))
                .collect::<std::result::Result<_, _>>()?;
            Ok(b.project(&idx)?)
        }
    }
}

// ---- TableProvider ----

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
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let names: Option<Vec<String>> = projection
            .map(|idx| idx.iter().map(|&i| self.schema.field(i).name().clone()).collect());
        let sql_filters: Vec<String> = filters.iter().filter_map(expr_to_sql).collect();

        let projected_schema = match &names {
            Some(ns) => {
                let idx: Vec<usize> = ns
                    .iter()
                    .map(|n| self.schema.index_of(n))
                    .collect::<std::result::Result<_, _>>()
                    .map_err(arrow_err)?;
                Arc::new(self.schema.project(&idx).map_err(arrow_err)?)
            }
            None => self.schema.clone(),
        };

        let partition = Arc::new(ConnectorPartition {
            conn: self.conn.clone(),
            table: self.table.clone(),
            names,
            filters: sql_filters,
            limit,
            schema: projected_schema.clone(),
        });
        let partitions: Vec<Arc<dyn PartitionStream>> = vec![partition];
        let exec = StreamingTableExec::try_new(
            projected_schema,
            partitions,
            None,
            std::iter::empty::<LexOrdering>(),
            false,
            limit,
        )?;
        Ok(Arc::new(exec))
    }
}

// ---- PartitionStream: stream batches from the connector ----

struct ConnectorPartition {
    conn: Arc<dyn Connector>,
    table: String,
    names: Option<Vec<String>>,
    filters: Vec<String>,
    limit: Option<usize>,
    schema: SchemaRef,
}

impl std::fmt::Debug for ConnectorPartition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorPartition").field("table", &self.table).finish()
    }
}

impl PartitionStream for ConnectorPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let (tx, rx) = tokio::sync::mpsc::channel::<DFResult<RecordBatch>>(4);
        let conn = self.conn.clone();
        let table = self.table.clone();
        let names = self.names.clone();
        let filters = self.filters.clone();
        let limit = self.limit;

        // The connector read is synchronous (and some drive their own
        // runtime), so it runs on a dedicated thread feeding the channel.
        std::thread::spawn(move || {
            let it = match conn.scan_batches(&table, names.as_deref(), &filters, limit) {
                Ok(it) => it,
                Err(e) => {
                    let _ = tx.blocking_send(Err(DataFusionError::External(e.into())));
                    return;
                }
            };
            for item in it {
                let r = item
                    .and_then(|b| project_batch(b, &names))
                    .map_err(|e| DataFusionError::External(e.into()));
                if tx.blocking_send(r).is_err() {
                    break;
                }
            }
        });

        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), ReceiverStream::new(rx)))
    }
}

// ---- filter translation ----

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
