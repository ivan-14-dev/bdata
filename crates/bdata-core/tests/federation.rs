use bdata_core::{FederationEngine, SqliteConnector};
use rusqlite::Connection;

#[test]
fn cross_database_join() {
    let dir = tempfile::tempdir().unwrap();
    let rh = dir.path().join("rh.db");
    let ventes = dir.path().join("ventes.db");

    // rh.db: (id INTEGER, nom TEXT)
    let conn = Connection::open(rh.to_str().unwrap()).unwrap();
    conn.execute("CREATE TABLE clients (id INTEGER, nom TEXT)", []).unwrap();
    for (id, nom) in [(1_i64, "Awa"), (2, "Ben")] {
        conn.execute("INSERT INTO clients VALUES (?1, ?2)", rusqlite::params![id, nom])
            .unwrap();
    }

    // ventes.db: (client_id INTEGER, montant REAL)
    let conn = Connection::open(ventes.to_str().unwrap()).unwrap();
    conn.execute("CREATE TABLE commandes (client_id INTEGER, montant REAL)", [])
        .unwrap();
    for (cid, m) in [(1_i64, 10.0_f64), (1, 5.0), (2, 30.0)] {
        conn.execute("INSERT INTO commandes VALUES (?1, ?2)", rusqlite::params![cid, m])
            .unwrap();
    }

    let mut engine = FederationEngine::new().unwrap();
    engine.add_source("rh", Box::new(SqliteConnector::open(rh.to_str().unwrap()).unwrap()));
    engine.add_source(
        "v",
        Box::new(SqliteConnector::open(ventes.to_str().unwrap()).unwrap()),
    );
    engine.load("rh", "clients").unwrap();
    engine.load("v", "commandes").unwrap();

    let (cols, rows) = engine
        .sql(
            "SELECT c.nom, COALESCE(SUM(o.montant), 0) AS total \
             FROM rh_clients c LEFT JOIN v_commandes o ON c.id = o.client_id \
             GROUP BY c.nom ORDER BY c.nom",
        )
        .unwrap();

    assert_eq!(cols, vec!["nom".to_string(), "total".to_string()]);
    assert_eq!(rows[0][0], "Awa");
    assert_eq!(rows[0][1], "15.0");
    assert_eq!(rows[1][0], "Ben");
    assert_eq!(rows[1][1], "30.0");
}
