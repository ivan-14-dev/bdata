use bdata_core::rowset::{LType, TableBuilder, Value};

#[test]
fn table_builder_mixed_types_including_date() {
    let mut tb = TableBuilder::new(&[
        ("id".to_string(), LType::Int),
        ("nom".to_string(), LType::Text),
        ("actif".to_string(), LType::Bool),
        ("jour".to_string(), LType::Date),
        ("quand".to_string(), LType::Timestamp),
    ]);
    // Exact types, plus some cross-type coercions and a null.
    tb.push_row([Value::Int(1), Value::Text("Awa".into()), Value::Bool(true), Value::Date(20000), Value::Timestamp(1_700_000_000_000_000)]);
    tb.push_row([Value::Null, Value::Int(42), Value::Int(1), Value::Null, Value::Null]);

    let batch = tb.finish().unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.num_columns(), 5);
    // New types map to Arrow Date32 / Timestamp, defined in one place.
    assert_eq!(batch.schema().field(3).data_type().to_string(), "Date32");
    assert!(batch.schema().field(4).data_type().to_string().starts_with("Timestamp"));
    assert_eq!(batch.schema().field(1).data_type().to_string(), "Utf8");
    assert_eq!(batch.schema().field(2).data_type().to_string(), "Boolean");
}

#[test]
fn table_builder_binary_and_time() {
    let mut tb = TableBuilder::new(&[
        ("blob".to_string(), LType::Binary),
        ("heure".to_string(), LType::Time),
    ]);
    tb.push_row([Value::Bytes(vec![1, 2, 3]), Value::Time(45_000_000_000)]);
    tb.push_row([Value::Null, Value::Null]);

    let batch = tb.finish().unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.schema().field(0).data_type().to_string(), "Binary");
    assert!(batch.schema().field(1).data_type().to_string().starts_with("Time64"));
}
