use super::*;
use arrow_array::{
    ArrayRef,
    builder::{ListBuilder, StringBuilder},
};
use rsigma_convert::backends::clickhouse::CorrelationDisplayMode as Mode;
use std::sync::Arc;
#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error(transparent)]
    Output(#[from] OutputError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}
fn batch(bodies: Vec<&str>) -> Result<RecordBatch, TestError> {
    let mut builder = ListBuilder::new(StringBuilder::new());
    for body in bodies {
        builder.values().append_value(body);
    }
    builder.append(true);
    let list = builder.finish();
    Ok(RecordBatch::try_from_iter(vec![(
        "correlation_events",
        Arc::new(list) as ArrayRef,
    )])?)
}
#[test]
fn display_full_preserves_json_and_independent_cap() -> Result<(), TestError> {
    let b = batch(vec![
        r#"{"id":18446744073709551616,"null":null}"#,
        r#"{"id":""}"#,
    ])?;
    let policy = CorrelationDisplayPolicy {
        mode: Mode::Full,
        max_events: 2,
    };
    let decoded = read(&b, 0, policy)?.ok_or(OutputError::Display)?;
    let json = serde_json::to_string(&decoded)?;
    assert!(json.contains("18446744073709551616"));
    assert!(json.contains(r#""null":null"#));
    assert!(
        read(
            &b,
            0,
            CorrelationDisplayPolicy {
                max_events: 1,
                ..policy
            }
        )
        .is_err()
    );
    Ok(())
}
#[test]
fn display_requires_exact_mode_and_json_objects() -> Result<(), TestError> {
    let policy = CorrelationDisplayPolicy {
        mode: Mode::Full,
        max_events: 10,
    };
    for invalid in ["null", "[]", "{", "{} garbage"] {
        assert!(read(&batch(vec![invalid])?, 0, policy).is_err());
    }
    let b = batch(vec!["{}"])?;
    assert!(
        read(
            &b,
            0,
            CorrelationDisplayPolicy {
                mode: Mode::Refs,
                ..policy
            }
        )
        .is_err()
    );
    assert!(read(&b, 0, CorrelationDisplayPolicy::default())?.is_none());
    assert!(read(&b, 1, policy).is_err());
    Ok(())
}

fn references(values: &[(Option<i64>, Option<&str>)]) -> Result<RecordBatch, TestError> {
    use arrow_array::builder::{Int64Builder, StructBuilder};
    use arrow_schema::{DataType, Field};
    let items = StructBuilder::new(
        vec![
            Field::new("timestamp", DataType::Int64, true),
            Field::new("id", DataType::Utf8, true),
        ],
        vec![
            Box::new(Int64Builder::new()),
            Box::new(StringBuilder::new()),
        ],
    );
    let mut builder = ListBuilder::new(items);
    for (ts, id) in values {
        builder
            .values()
            .field_builder::<Int64Builder>(0)
            .ok_or(OutputError::Display)?
            .append_option(*ts);
        builder
            .values()
            .field_builder::<StringBuilder>(1)
            .ok_or(OutputError::Display)?
            .append_option(*id);
        builder.values().append(true);
    }
    builder.append(true);
    Ok(RecordBatch::try_from_iter(vec![(
        "correlation_event_refs",
        Arc::new(builder.finish()) as ArrayRef,
    )])?)
}
#[test]
fn display_refs_keep_null_empty_ids_and_signed_microseconds() -> Result<(), TestError> {
    let b = references(&[(Some(-1), None), (Some(1), Some("")), (Some(2), Some("id"))])?;
    let p = CorrelationDisplayPolicy {
        mode: Mode::Refs,
        max_events: 3,
    };
    let value = read(&b, 0, p)?.ok_or(OutputError::Display)?;
    let json = serde_json::to_value(value)?;
    assert_eq!(
        json,
        serde_json::json!({"mode":"refs", "events":[{"timestamp_micros":-1,"id":null},{"timestamp_micros":1,"id":""},{"timestamp_micros":2,"id":"id"}]})
    );
    assert!(read(&references(&[(None, Some("id"))])?, 0, p).is_err());
    let oversized = "x".repeat(1024 * 1024 + 1);
    assert!(read(&references(&[(Some(1), Some(&oversized))])?, 0, p).is_err());
    Ok(())
}
#[test]
fn display_missing_and_conflicting_columns_are_rejected_without_rows() -> Result<(), TestError> {
    let b = batch(vec![])?;
    let r = references(&[])?;
    let both = RecordBatch::try_from_iter(vec![
        ("correlation_events", Arc::clone(b.column(0))),
        ("correlation_event_refs", Arc::clone(r.column(0))),
    ])?;
    for mode in [Mode::Full, Mode::Refs] {
        assert!(validate(&both.schema(), mode).is_err());
    }
    let empty = arrow_schema::Schema::empty();
    assert!(validate(&empty, Mode::Full).is_err());
    assert!(validate(&empty, Mode::Refs).is_err());
    assert_eq!(validate(&empty, Mode::None)?, None);
    Ok(())
}
