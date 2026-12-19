//! Integration tests for the MongoDB and Elasticsearch connectors.
//!
//! These need a real server and are **skipped unless** the matching
//! environment variable is set, so the default `cargo test` run (and
//! machines without those servers) stay green. CI provides the servers
//! and seeds a known dataset, then sets the variables:
//!
//!   BDATA_MONGO_URI   e.g. mongodb://127.0.0.1:27017   (db `bdata_it`, collection `people`, 2 docs)
//!   BDATA_ES_URL      e.g. http://127.0.0.1:9200       (index `people`, 2 docs)

use bdata_core::connectors::Connector;
use bdata_core::{ElasticConnector, MongoConnector};

#[test]
fn mongo_connector_reads_a_collection() {
    let uri = match std::env::var("BDATA_MONGO_URI") {
        Ok(v) => v,
        Err(_) => {
            eprintln!("skipped: BDATA_MONGO_URI not set");
            return;
        }
    };
    let conn = MongoConnector::new(&uri, "bdata_it");
    let tables = conn.list_tables().expect("list_tables");
    assert!(tables.iter().any(|t| t == "people"), "collection 'people' not found in {tables:?}");
    let batch = conn.scan("people").expect("scan people");
    assert_eq!(batch.num_rows(), 2, "expected 2 seeded documents");
    assert!(batch.num_columns() >= 2, "expected at least nom/ville columns");
    // limit pushdown: ask for one document
    let limited = conn.scan_opts("people", None, &[], Some(1)).expect("scan_opts limit");
    assert_eq!(limited.num_rows(), 1, "limit=1 should return a single document");
    // equality predicate pushdown: ville = 'Douala' matches the single Awa doc
    let filtered = conn
        .scan_opts("people", None, &["(\"ville\" = 'Douala')".to_string()], None)
        .expect("scan_opts equality");
    assert_eq!(filtered.num_rows(), 1, "ville='Douala' should match one document");
    // array field maps to an Arrow List column
    let schema = batch.schema();
    let tags = schema.field_with_name("tags").expect("tags column");
    assert!(tags.data_type().to_string().starts_with("List"),
            "array field should map to List, got {}", tags.data_type());
}

#[test]
fn elastic_connector_reads_an_index() {
    let base = match std::env::var("BDATA_ES_URL") {
        Ok(v) => v,
        Err(_) => {
            eprintln!("skipped: BDATA_ES_URL not set");
            return;
        }
    };
    let conn = ElasticConnector::new(&base);
    let tables = conn.list_tables().expect("list_tables");
    assert!(tables.iter().any(|t| t == "people"), "index 'people' not found in {tables:?}");
    let batch = conn.scan("people").expect("scan people");
    assert!(batch.num_rows() >= 2, "expected at least 2 seeded documents");
    // limit pushdown: size=1
    let limited = conn.scan_opts("people", None, &[], Some(1)).expect("scan_opts limit");
    assert_eq!(limited.num_rows(), 1, "limit=1 should return a single hit");
}
