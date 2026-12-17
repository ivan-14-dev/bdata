//! Proves projection + filter pushdown reach the source (SQLite),
//! and that an end-to-end SQL query through the engine is correct.

use rusqlite::Connection;

use bdata_core::connectors::Connector;
use bdata_core::{FederationEngine, SqliteConnector};

fn seed(path: &str) {
    let c = Connection::open(path).unwrap();
    c.execute("CREATE TABLE clients (id INTEGER, nom TEXT, ville TEXT)", []).unwrap();
    for (id, nom, ville) in [(1, "Awa", "Douala"), (2, "Ben", "Yaounde"), (3, "Clara", "Douala")] {
        c.execute("INSERT INTO clients VALUES (?1, ?2, ?3)", rusqlite::params![id, nom, ville]).unwrap();
    }
}

#[test]
fn scan_opts_pushes_projection_and_filter() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("rh.db");
    seed(p.to_str().unwrap());

    let conn = SqliteConnector::open(p.to_str().unwrap()).unwrap();
    // Ask for only `nom`, filtered to id = 2, limited: this is pushed as
    // SELECT "nom" FROM "clients" WHERE ("id" = 2) LIMIT 10 inside SQLite.
    let batch = conn
        .scan_opts(
            "clients",
            Some(&["nom".to_string()]),
            &["(\"id\" = 2)".to_string()],
            Some(10),
        )
        .unwrap();

    assert_eq!(batch.num_columns(), 1, "projection should keep a single column");
    assert_eq!(batch.schema().field(0).name(), "nom");
    assert_eq!(batch.num_rows(), 1, "filter should keep a single row");
}

#[test]
fn engine_query_with_where_and_projection() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("rh.db");
    seed(p.to_str().unwrap());

    let mut eng = FederationEngine::new().unwrap();
    eng.add_source("rh", Box::new(SqliteConnector::open(p.to_str().unwrap()).unwrap()));
    eng.load("rh", "clients").unwrap();

    let (cols, rows) = eng
        .sql("SELECT nom FROM rh_clients WHERE ville = 'Douala' ORDER BY nom")
        .unwrap();
    assert_eq!(cols, vec!["nom".to_string()]);
    assert_eq!(rows, vec![vec!["Awa".to_string()], vec!["Clara".to_string()]]);
}

#[test]
fn engine_query_in_like_between() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("rh.db");
    seed(p.to_str().unwrap());

    let mut eng = FederationEngine::new().unwrap();
    eng.add_source("rh", Box::new(SqliteConnector::open(p.to_str().unwrap()).unwrap()));
    eng.load("rh", "clients").unwrap();

    // IN
    let (_, rows) = eng
        .sql("SELECT nom FROM rh_clients WHERE ville IN ('Douala') ORDER BY nom")
        .unwrap();
    assert_eq!(rows, vec![vec!["Awa".to_string()], vec!["Clara".to_string()]]);

    // LIKE
    let (_, rows) = eng.sql("SELECT nom FROM rh_clients WHERE nom LIKE 'A%'").unwrap();
    assert_eq!(rows, vec![vec!["Awa".to_string()]]);

    // BETWEEN
    let (_, rows) = eng
        .sql("SELECT nom FROM rh_clients WHERE id BETWEEN 1 AND 2 ORDER BY id")
        .unwrap();
    assert_eq!(rows, vec![vec!["Awa".to_string()], vec!["Ben".to_string()]]);
}
