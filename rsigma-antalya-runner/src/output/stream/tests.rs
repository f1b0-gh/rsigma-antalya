use super::*;
use arrow_array::ArrayRef;

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error(transparent)]
    Output(#[from] OutputError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

#[test]
fn aggregate_numbers_preserve_integer_precision_and_refuse_null() -> Result<(), TestError> {
    let large = (1_u64 << 53) + 1;
    let batch = RecordBatch::try_from_iter(vec![(
        "event_count",
        Arc::new(UInt64Array::from(vec![large])) as ArrayRef,
    )])?;
    let json = serde_json::to_value(read_aggregate(&batch, 0, CorrelationType::EventCount)?)?;
    assert_eq!(json["value"].as_u64(), Some(large));
    assert!(matches!(
        read_aggregate(&batch, 1, CorrelationType::EventCount),
        Err(OutputError::Hit(AlertError::Bounds))
    ));
    let batch = RecordBatch::try_from_iter(vec![(
        "value_sum",
        Arc::new(Float64Array::from(vec![None])) as ArrayRef,
    )])?;
    assert!(matches!(
        read_aggregate(&batch, 0, CorrelationType::ValueSum),
        Err(OutputError::Hit(AlertError::NullField))
    ));
    Ok(())
}

#[test]
fn aggregate_nonfinite_numbers_have_explicit_json_values() -> Result<(), TestError> {
    for (value, encoded) in [
        (f64::INFINITY, "Infinity"),
        (f64::NEG_INFINITY, "-Infinity"),
        (f64::NAN, "NaN"),
    ] {
        let batch = RecordBatch::try_from_iter(vec![(
            "value_sum",
            Arc::new(Float64Array::from(vec![value])) as ArrayRef,
        )])?;
        let aggregate = read_aggregate(&batch, 0, CorrelationType::ValueSum)?;
        let json = serde_json::to_value(aggregate)?;
        assert_eq!(json["value"], encoded);
    }
    Ok(())
}

#[test]
fn temporal_summary_requires_both_ordered_timestamp_bounds() -> Result<(), TestError> {
    let batch = RecordBatch::try_from_iter(vec![
        (
            "distinct_rules",
            Arc::new(UInt64Array::from(vec![2])) as ArrayRef,
        ),
        (
            "first_seen",
            Arc::new(TimestampMicrosecondArray::from(vec![20]).with_timezone("UTC")) as ArrayRef,
        ),
        (
            "last_seen",
            Arc::new(TimestampMicrosecondArray::from(vec![10]).with_timezone("UTC")) as ArrayRef,
        ),
    ])?;
    assert!(matches!(
        read_aggregate(&batch, 0, CorrelationType::Temporal),
        Err(OutputError::Aggregate)
    ));
    let missing = RecordBatch::try_from_iter(vec![(
        "distinct_rules",
        Arc::new(UInt64Array::from(vec![2])) as ArrayRef,
    )])?;
    assert!(matches!(
        validate_metric(&missing.schema(), CorrelationType::TemporalOrdered),
        Err(OutputError::Hit(AlertError::MissingField))
    ));
    Ok(())
}
