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
fn aggregate_numbers_preserve_integer_precision_and_refuse_nonfinite_or_null()
-> Result<(), TestError> {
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
    for value in [
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        None,
    ] {
        let batch = RecordBatch::try_from_iter(vec![(
            "value_sum",
            Arc::new(Float64Array::from(vec![value])) as ArrayRef,
        )])?;
        let error = read_aggregate(&batch, 0, CorrelationType::ValueSum);
        if value.is_none() {
            assert!(matches!(
                error,
                Err(OutputError::Hit(AlertError::NullField))
            ));
        } else {
            assert!(matches!(error, Err(OutputError::Aggregate)));
        }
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
