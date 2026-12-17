use std::fs;

use bdata_core::{FederationEngine, FileConnector};

#[test]
fn csv_connector_cross_join() {
    let dir = tempfile::tempdir().unwrap();
    let clients = dir.path().join("clients.csv");
    let ventes = dir.path().join("ventes.csv");
    fs::write(&clients, "id,nom\n1,Awa\n2,Ben\n").unwrap();
    fs::write(&ventes, "client_id,montant\n1,15000.0\n2,30000.0\n1,5000.0\n").unwrap();

    let mut eng = FederationEngine::new().unwrap();
    eng.add_source("c", Box::new(FileConnector::csv(clients.to_str().unwrap()).unwrap()));
    eng.add_source("v", Box::new(FileConnector::csv(ventes.to_str().unwrap()).unwrap()));
    eng.load("c", "clients").unwrap();
    eng.load("v", "ventes").unwrap();

    let (cols, rows) = eng
        .sql(
            "SELECT c.nom, SUM(v.montant) AS total FROM c_clients c \
             JOIN v_ventes v ON c.id = v.client_id GROUP BY c.nom ORDER BY c.nom",
        )
        .unwrap();
    assert_eq!(cols, vec!["nom".to_string(), "total".to_string()]);
    assert_eq!(rows[0], vec!["Awa".to_string(), "20000.0".to_string()]);
    assert_eq!(rows[1], vec!["Ben".to_string(), "30000.0".to_string()]);
}

#[test]
fn json_connector_reads_ndjson() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("produits.json");
    fs::write(&p, "{\"ref\":\"A\",\"prix\":12.5}\n{\"ref\":\"B\",\"prix\":7.0}\n").unwrap();

    let mut eng = FederationEngine::new().unwrap();
    eng.add_source("cat", Box::new(FileConnector::json(p.to_str().unwrap()).unwrap()));
    eng.load("cat", "produits").unwrap();

    let (cols, rows) = eng.sql("SELECT ref, prix FROM cat_produits ORDER BY ref").unwrap();
    assert!(cols.contains(&"ref".to_string()) && cols.contains(&"prix".to_string()));
    assert_eq!(rows.len(), 2);
}
