use bdata_core::rowset::{LType, TableBuilder, Value};

#[test]
fn table_builder_mixed_types_including_date() {
    let mut tb = TableBuilder::new(&[
        ("id".to_string(), LType::Int),
        ("nom".to_string(), LType::Text),
        ("actif".to_string(), LType::Bool),
        ("jour".to_string(), LType::Date),
    ]);
    // Exact types, plus some cross-type coercions and a null.
    tb.push_row([Value::Int(1), Value::Text("Awa".into()), Value::Bool(true), Value::Date(20000)]);
    tb.push_row([Value::Null, Value::Int(42), Value::Int(1), Value::Null]);

    let batch = tb.finish().unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.num_columns(), 4);
    // The new Date type maps to Arrow Date32, defined in one place.
    assert_eq!(batch.schema().field(3).data_type().to_string(), "Date32");
    assert_eq!(batch.schema().field(1).data_type().to_string(), "Utf8");
    assert_eq!(batch.schema().field(2).data_type().to_string(), "Boolean");
}
