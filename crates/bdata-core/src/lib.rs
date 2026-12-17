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

pub use connectors::elastic::ElasticConnector;
pub use connectors::files::FileConnector;
pub use connectors::mongo::MongoConnector;
pub use connectors::postgres::PostgresConnector;
pub use connectors::redis::RedisConnector;
pub use connectors::sqlite::SqliteConnector;
pub use connectors::Connector;
pub use engine::FederationEngine;
