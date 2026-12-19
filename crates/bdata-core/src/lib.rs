//! BDATA Rust kernel.
//!
//! The kernel owns the performance-critical layers: the `Connector`
//! abstraction, the built-in connectors, and the cross-source
//! federation engine built on Apache DataFusion. Higher-level analysis
//! and the AI layer live in the Python layers on top, reached through
//! the PyO3 bindings in the `bdata-py` crate.

pub mod connectors;
pub mod engine;
pub mod provider;
pub mod rowset;

pub use connectors::duckdb::DuckDBConnector;
pub use connectors::elastic::ElasticConnector;
pub use connectors::files::FileConnector;
pub use connectors::graphql::GraphQLConnector;
pub use connectors::mongo::MongoConnector;
pub use connectors::mysql::MysqlConnector;
pub use connectors::oracle::OracleConnector;
pub use connectors::postgres::PostgresConnector;
pub use connectors::redis::RedisConnector;
pub use connectors::rest::RestConnector;
pub use connectors::rest::RestResource;
pub use connectors::snowflake::SnowflakeConnector;
pub use connectors::sqlserver::SqlServerConnector;
pub use connectors::bigquery::BigQueryConnector;
pub use connectors::kafka::KafkaConnector;
pub use connectors::cassandra::CassandraConnector;
pub use connectors::sqlite::SqliteConnector;
pub use connectors::Connector;
pub use engine::FederationEngine;
