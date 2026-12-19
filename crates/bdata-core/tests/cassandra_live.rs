use bdata_core::connectors::cassandra::CassandraConnector;
use bdata_core::Connector;

// Live integration test: requires a reachable Cassandra/ScyllaDB and
// BDATA_CASSANDRA_CONNINFO (e.g. "contact_points=127.0.0.1 port=9042 keyspace=test").
// Ignored by default; run with: BDATA_CASSANDRA_CONNINFO="..." cargo test --test cassandra_live -- --ignored
#[test]
#[ignore]
fn cassandra_live_integration() {
    let Ok(conninfo) = std::env::var("BDATA_CASSANDRA_CONNINFO") else {
        eprintln!("BDATA_CASSANDRA_CONNINFO not set; skipping live cassandra test");
        return;
    };
    let c = match CassandraConnector::open(&conninfo) {
        Ok(c) => c,
        Err(e) => panic!("open failed: {e}"),
    };
    let tables = Connector::list_tables(&c).expect("list_tables");
    assert!(!tables.is_empty(), "expected at least one table, got none");
    for t in &tables {
        let schema = c.schema(t).expect("schema");
        let scan = c.scan(t).expect("scan");
        assert_eq!(
            schema.fields().len(),
            scan.schema().fields().len(),
            "schema/scan column count mismatch for {t}"
        );
        for (sf, rf) in schema.fields().iter().zip(scan.schema().fields()) {
            assert_eq!(sf.name(), rf.name(), "column name mismatch for {t}: {} vs {}", sf.name(), rf.name());
        }
    }
}