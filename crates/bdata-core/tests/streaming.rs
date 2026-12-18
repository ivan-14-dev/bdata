use rusqlite::Connection;

use bdata_core::connectors::Connector;
use bdata_core::{FederationEngine, SqliteConnector};

fn seed(path: &str, n: i64) {
    let conn = Connection::open(path).unwrap();
    conn.execute("CREATE TABLE big (id INTEGER, v REAL)", []).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    for i in 0..n {
        tx.execute("INSERT INTO big VALUES (?1, ?2)", rusqlite::params![i, i as f64]).unwrap();
    }
    tx.commit().unwrap();
}

#[test]
fn scan_batches_chunks_large_tables() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("big.db");
    seed(p.to_str().unwrap(), 20_000);

    let conn = SqliteConnector::open(p.to_str().unwrap()).unwrap();
    let it = conn.scan_batches("big", None, &[], None).unwrap();

    let mut batches = 0usize;
    let mut rows = 0usize;
    for b in it {
        let b = b.unwrap();
        batches += 1;
        rows += b.num_rows();
    }
    assert_eq!(rows, 20_000, "all rows must stream through");
    assert!(batches >= 2, "large table should arrive in several batches, got {batches}");
}

#[test]
fn engine_query_over_streamed_source() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("big.db");
    seed(p.to_str().unwrap(), 20_000);

    let mut eng = FederationEngine::new().unwrap();
    eng.add_source("s", Box::new(SqliteConnector::open(p.to_str().unwrap()).unwrap()));
    eng.load("s", "big").unwrap();

    let (_, rows) = eng.sql("SELECT COUNT(*) AS n, SUM(v) AS s FROM s_big").unwrap();
    assert_eq!(rows[0][0], "20000");
    // sum of 0..20000 = 199_990_000 (formatted as a float)
    assert_eq!(rows[0][1].parse::<f64>().unwrap(), 199_990_000.0);
}
