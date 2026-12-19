//! Integration test for the PostgreSQL connector's type mapping.
//!
//! Skipped unless `BDATA_PG_URL` is set (e.g.
//! `host=127.0.0.1 port=5432 user=postgres dbname=postgres`). CI provides a
//! PostgreSQL service and seeds a `prix` table:
//!   CREATE TABLE prix(id serial primary key, libelle text,
//!                     montant numeric(18,4), uid uuid default gen_random_uuid(),
//!                     meta jsonb);
//!   INSERT INTO prix(libelle, montant, meta)
//!     VALUES ('cafe', 1234.5678, '{"bio":true}'), ('the', 0.0001, '{}');

use bdata_core::connectors::Connector;
use bdata_core::PostgresConnector;

#[test]
fn postgres_type_mapping() {
    let conninfo = match std::env::var("BDATA_PG_URL") {
        Ok(v) => v,
        Err(_) => {
            eprintln!("skipped: BDATA_PG_URL not set");
            return;
        }
    };
    let conn = PostgresConnector::new(&conninfo);
    let tables = conn.list_tables().expect("list_tables");
    assert!(tables.iter().any(|t| t == "prix"), "table 'prix' not found in {tables:?}");

    let batch = conn.scan("prix").expect("scan prix");
    assert_eq!(batch.num_rows(), 2);
    let schema = batch.schema();

    // numeric -> native Decimal128 (not float)
    let montant = schema.field_with_name("montant").expect("montant column");
    assert!(
        montant.data_type().to_string().starts_with("Decimal128"),
        "montant should map to Decimal128, got {}", montant.data_type()
    );
    // uuid and jsonb surface as text
    assert_eq!(schema.field_with_name("uid").unwrap().data_type().to_string(), "Utf8");
    assert_eq!(schema.field_with_name("meta").unwrap().data_type().to_string(), "Utf8");
}
