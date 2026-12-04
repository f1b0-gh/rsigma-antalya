use super::*;
use arrow_array::ArrayRef;
use arrow_array::{TimestampMicrosecondArray, TimestampNanosecondArray};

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
    let json = serde_json::to_value(read_aggregate(
        &batch,
        0,
        CorrelationType::EventCount,
        false,
    )?)?;
    assert_eq!(json["value"].as_u64(), Some(large));
    assert!(matches!(
        read_aggregate(&batch, 1, CorrelationType::EventCount, false),
        Err(OutputError::Hit(AlertError::Bounds))
    ));
    let batch = RecordBatch::try_from_iter(vec![(
        "value_sum",
        Arc::new(Float64Array::from(vec![None])) as ArrayRef,
    )])?;
    assert!(matches!(
        read_aggregate(&batch, 0, CorrelationType::ValueSum, false),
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
        let aggregate = read_aggregate(&batch, 0, CorrelationType::ValueSum, false)?;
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
        read_aggregate(&batch, 0, CorrelationType::Temporal, false),
        Err(OutputError::Aggregate)
    ));
    let missing = RecordBatch::try_from_iter(vec![(
        "distinct_rules",
        Arc::new(UInt64Array::from(vec![2])) as ArrayRef,
    )])?;
    assert!(matches!(
        validate_metric(&missing.schema(), CorrelationType::TemporalOrdered, false),
        Err(OutputError::Hit(AlertError::MissingField))
    ));
    Ok(())
}

#[test]
fn event_aggregates_decode_all_kinds_without_inventing_temporal_bounds() -> Result<(), TestError> {
    let batch = RecordBatch::try_from_iter(vec![(
        "correlation_value",
        Arc::new(Float64Array::from(vec![2.0])) as ArrayRef,
    )])?;
    for metric in [
        CorrelationType::EventCount,
        CorrelationType::ValueCount,
        CorrelationType::ValueSum,
        CorrelationType::ValueAvg,
        CorrelationType::ValueMedian,
        CorrelationType::ValuePercentile,
        CorrelationType::Temporal,
        CorrelationType::TemporalOrdered,
    ] {
        let value = serde_json::to_value(read_event_aggregate(&batch, 0, metric)?)?;
        assert_eq!(value["value"], 2.0);
        assert!(value.get("first_seen_micros").is_none());
        assert!(value.get("last_seen_micros").is_none());
    }
    Ok(())
}

#[test]
fn temporal_summary_preserves_adjacent_nanoseconds() -> Result<(), TestError> {
    let batch = RecordBatch::try_from_iter(vec![
        (
            "distinct_rules",
            Arc::new(UInt64Array::from(vec![2])) as ArrayRef,
        ),
        (
            "first_seen",
            Arc::new(TimestampNanosecondArray::from(vec![-2]).with_timezone("UTC")) as ArrayRef,
        ),
        (
            "last_seen",
            Arc::new(TimestampNanosecondArray::from(vec![-1]).with_timezone("UTC")) as ArrayRef,
        ),
    ])?;
    let value = serde_json::to_value(read_aggregate(
        &batch,
        0,
        CorrelationType::TemporalOrdered,
        true,
    )?)?;
    assert_eq!(value["first_seen_nanos"], -2);
    assert_eq!(value["last_seen_nanos"], -1);
    assert_eq!(value["last_seen_micros"], -1);
    Ok(())
}
