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

#[test]
fn table_builder_decimal() {
    use datafusion::arrow::array::{Array, Decimal128Array};
    let mut tb = TableBuilder::new(&[("prix".to_string(), LType::Decimal(10))]);
    // 123.45 at scale 10 => 123.45 * 1e10
    tb.push_row([Value::Decimal(1_234_500_000_000)]);
    tb.push_row([Value::Null]);
    let batch = tb.finish().unwrap();
    assert_eq!(batch.schema().field(0).data_type().to_string(), "Decimal128(38, 10)");
    let col = batch.column(0).as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(col.value(0), 1_234_500_000_000);
    assert!(col.is_null(1));
}

#[test]
fn table_builder_decimal_configurable_scale() {
    // a different scale is honoured per column
    let mut tb = TableBuilder::new(&[("taux".to_string(), LType::Decimal(2))]);
    tb.push_row([Value::Decimal(1250)]); // 12.50 at scale 2
    let batch = tb.finish().unwrap();
    assert_eq!(batch.schema().field(0).data_type().to_string(), "Decimal128(38, 2)");
}

#[test]
fn table_builder_list() {
    use datafusion::arrow::array::{Array, ListArray, StringArray};
    let mut tb = TableBuilder::new(&[("tags".to_string(), LType::List)]);
    tb.push_row([Value::List(vec!["a".into(), "b".into(), "c".into()])]);
    tb.push_row([Value::Null]);
    let batch = tb.finish().unwrap();
    assert!(batch.schema().field(0).data_type().to_string().starts_with("List"));
    let list = batch.column(0).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value_length(0), 3);
    assert!(list.is_null(1));
    let first = list.value(0);
    let items = first.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(items.value(0), "a");
}
