//! PyO3 bindings: expose the Rust kernel to Python as `import bdata`.
//!
//! The Python analysis and AI layers drive the kernel through this
//! module. Only a thin, stable surface is exposed here; all the heavy
//! lifting stays in `bdata-core`.

use bdata_core::{
    BigQueryConnector, CassandraConnector, DuckDBConnector, ElasticConnector, FederationEngine, FileConnector,
    GraphQLConnector, KafkaConnector, MysqlConnector, MongoConnector, OracleConnector,
    PostgresConnector, RedisConnector, RestConnector, RestResource, SnowflakeConnector,
    SqliteConnector, SqlServerConnector,
};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use serde_json::Value;
use std::collections::BTreeMap;

fn e2p(e: anyhow::Error) -> PyErr {
    PyRuntimeError::new_err(e.to_string())
}

/// The federation engine, usable from Python.
#[pyclass(unsendable)]
struct Engine {
    inner: FederationEngine,
}

#[pymethods]
impl Engine {
    #[new]
    fn new() -> PyResult<Self> {
        Ok(Self {
            inner: FederationEngine::new().map_err(e2p)?,
        })
    }

    /// Register an SQLite source under an alias.
    fn add_sqlite(&mut self, alias: String, path: String) -> PyResult<()> {
        let conn = SqliteConnector::open(&path).map_err(e2p)?;
        self.inner.add_source(&alias, Box::new(conn));
        Ok(())
    }

    /// Register a PostgreSQL source from a libpq connection string.
    fn add_postgres(&mut self, alias: String, conninfo: String) -> PyResult<()> {
        self.inner.add_source(&alias, Box::new(PostgresConnector::new(&conninfo)));
        Ok(())
    }

    /// Register a Redis source (tables = `name:*` HASH keys).
    fn add_redis(&mut self, alias: String, url: String) -> PyResult<()> {
        self.inner.add_source(&alias, Box::new(RedisConnector::new(&url)));
        Ok(())
    }

    /// Register a MongoDB source (tables = collections).
    fn add_mongo(&mut self, alias: String, uri: String, db: String) -> PyResult<()> {
        self.inner.add_source(&alias, Box::new(MongoConnector::new(&uri, &db)));
        Ok(())
    }

    /// Register an Elasticsearch source (tables = indices).
    fn add_elastic(&mut self, alias: String, base_url: String) -> PyResult<()> {
        self.inner.add_source(&alias, Box::new(ElasticConnector::new(&base_url)));
        Ok(())
    }

    /// Register a DuckDB file source.
    fn add_duckdb(&mut self, alias: String, path: String) -> PyResult<()> {
        let conn = DuckDBConnector::open(&path).map_err(e2p)?;
        self.inner.add_source(&alias, Box::new(conn));
        Ok(())
    }

    /// Register a MySQL / MariaDB source from a connection string.
    fn add_mysql(&mut self, alias: String, conninfo: String) -> PyResult<()> {
        let conn = MysqlConnector::open(&conninfo).map_err(e2p)?;
        self.inner.add_source(&alias, Box::new(conn));
        Ok(())
    }

    /// Register an Oracle source from a connection string.
    ///
    /// Accepted forms: "user/pass@host:port/service" or
    /// "user=...,password=...,connect_string=...".
    fn add_oracle(&mut self, alias: String, conninfo: String) -> PyResult<()> {
        let conn = OracleConnector::open(&conninfo).map_err(e2p)?;
        self.inner.add_source(&alias, Box::new(conn));
        Ok(())
    }

    /// Register a Snowflake source from a connection string.
    ///
    /// "user=...,password=...,account=...,warehouse=...,database=...,schema=...,role=...".
    fn add_snowflake(&mut self, alias: String, conninfo: String) -> PyResult<()> {
        let conn = SnowflakeConnector::open(&conninfo).map_err(e2p)?;
        self.inner.add_source(&alias, Box::new(conn));
        Ok(())
    }

    /// Register a BigQuery source from a connection string.
    ///
    /// "project=...,dataset=...,credentials_json=..." (credentials_json optional;
    /// falls back to GOOGLE_APPLICATION_CREDENTIALS).
    fn add_bigquery(&mut self, alias: String, conninfo: String) -> PyResult<()> {
        let conn = BigQueryConnector::open(&conninfo).map_err(e2p)?;
        self.inner.add_source(&alias, Box::new(conn));
        Ok(())
    }

    /// Register a Kafka topic as a read-only table.
    ///
    /// "brokers=host:9092,topic=my_topic,group_id=bdata" or "host:9092/my_topic".
    /// Columns: key, value, timestamp, partition, offset.
    fn add_kafka(&mut self, alias: String, conninfo: String) -> PyResult<()> {
        let conn = KafkaConnector::open(&conninfo).map_err(e2p)?;
        self.inner.add_source(&alias, Box::new(conn));
        Ok(())
    }

    /// Register a SQL Server / Azure SQL source from a connection string.
    ///
    /// "host=...,port=1433,database=...,user=...,password=..." or
    /// "server=host,port/database user=... password=...".
    fn add_sqlserver(&mut self, alias: String, conninfo: String) -> PyResult<()> {
        let conn = SqlServerConnector::open(&conninfo).map_err(e2p)?;
        self.inner.add_source(&alias, Box::new(conn));
        Ok(())
    }

    /// Register a Cassandra / ScyllaDB source from a connection string.
    ///
    /// "contact_points=host1,host2,port=9042,keyspace=app,user=...,password=...".
    fn add_cassandra(&mut self, alias: String, conninfo: String) -> PyResult<()> {
        let conn = CassandraConnector::open(&conninfo).map_err(e2p)?;
        self.inner.add_source(&alias, Box::new(conn));
        Ok(())
    }

    /// Register an API REST source.
    ///
    /// `resources` is JSON: `[{"name":"users","path":"/users","json_path":""}, ...]`.
    /// `token` is an optional bearer token.
    fn add_rest(&mut self, alias: String, base_url: String, resources: String, token: Option<String>) -> PyResult<()> {
        let res: Vec<RestResource> = serde_json::from_str(&resources)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        let conn = RestConnector::open(&base_url, res, token).map_err(e2p)?;
        self.inner.add_source(&alias, Box::new(conn));
        Ok(())
    }

    /// Register a GraphQL source.
    ///
    /// `variables` is optional JSON object; `root_path` is the dotted path
    /// inside `data` to the result array.
    fn add_graphql(&mut self, alias: String, url: String, query: String, root_path: String,
                   token: Option<String>, variables: Option<String>) -> PyResult<()> {
        let vars: BTreeMap<String, Value> = match variables {
            Some(v) => serde_json::from_str(&v)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?,
            None => BTreeMap::new(),
        };
        let conn = GraphQLConnector::open(&url, &query, &root_path, token, vars).map_err(e2p)?;
        self.inner.add_source(&alias, Box::new(conn));
        Ok(())
    }

    /// Register a CSV file as a source. Returns its table name (file stem).
    fn add_csv(&mut self, alias: String, path: String) -> PyResult<String> {
        let conn = FileConnector::csv(&path).map_err(e2p)?;
        let table = conn.table_name().to_string();
        self.inner.add_source(&alias, Box::new(conn));
        Ok(table)
    }

    /// Register a Parquet file as a source. Returns its table name (file stem).
    fn add_parquet(&mut self, alias: String, path: String) -> PyResult<String> {
        let conn = FileConnector::parquet(&path).map_err(e2p)?;
        let table = conn.table_name().to_string();
        self.inner.add_source(&alias, Box::new(conn));
        Ok(table)
    }

    /// Register an NDJSON file (one JSON object per line). Returns the table name.
    fn add_json(&mut self, alias: String, path: String) -> PyResult<String> {
        let conn = FileConnector::json(&path).map_err(e2p)?;
        let table = conn.table_name().to_string();
        self.inner.add_source(&alias, Box::new(conn));
        Ok(table)
    }

    /// Register an Excel (.xlsx) file; reads its first sheet. Returns the table name.
    fn add_excel(&mut self, alias: String, path: String) -> PyResult<String> {
        let conn = FileConnector::excel(&path).map_err(e2p)?;
        let table = conn.table_name().to_string();
        self.inner.add_source(&alias, Box::new(conn));
        Ok(table)
    }

    /// Catalog: list of (alias, [tables]) across all sources.
    fn sources(&self) -> PyResult<Vec<(String, Vec<String>)>> {
        self.inner.sources().map_err(e2p)
    }

    /// Remove a source and drop the views it had loaded.
    fn remove_source(&mut self, alias: String) -> PyResult<()> {
        self.inner.remove_source(&alias).map_err(e2p)
    }

    /// Materialise one source table for querying; returns the view name.
    fn load(&mut self, alias: String, table: String) -> PyResult<String> {
        self.inner.load(&alias, &table).map_err(e2p)
    }

    /// Run federated SQL. Returns (column_names, rows_as_strings).
    fn sql(&self, query: String) -> PyResult<(Vec<String>, Vec<Vec<String>>)> {
        self.inner.sql(&query).map_err(e2p)
    }

    /// Run federated SQL and return the typed result as Arrow IPC bytes.
    /// Read in Python with `polars.read_ipc(...)` or `pyarrow`.
    fn sql_ipc<'py>(&self, py: Python<'py>, query: String) -> PyResult<Bound<'py, PyBytes>> {
        let bytes = self.inner.sql_ipc(&query).map_err(e2p)?;
        Ok(PyBytes::new(py, &bytes))
    }

    /// Return the DataFusion physical plan for a federated query (EXPLAIN).
    fn explain(&self, query: String) -> PyResult<String> {
        self.inner.explain(&query).map_err(e2p)
    }

    /// Allow or forbid writes (forbidden by default).
    fn set_read_only(&mut self, read_only: bool) {
        self.inner.set_read_only(read_only);
    }

    /// Run a write statement against a source; returns affected rows.
    fn execute(&self, alias: String, sql: String) -> PyResult<u64> {
        self.inner.execute(&alias, &sql).map_err(e2p)
    }

    /// Save a reusable named view from a federated SQL query.
    fn create_view(&self, name: String, sql: String) -> PyResult<()> {
        self.inner.create_view(&name, &sql).map_err(e2p)
    }
}

#[pymodule]
fn bdata(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Engine>()?;
    m.add("__doc__", "BDATA Rust kernel: connect to and cross many databases.")?;
    Ok(())
}
