//! Bounded display payloads borrowing original JSON bytes from verified Arrow rows.
use super::OutputError;
use arrow_array::{
    Array, BinaryArray, Int64Array, LargeBinaryArray, LargeStringArray, ListArray, RecordBatch,
    StringArray, StructArray,
};
use arrow_schema::{DataType, Schema};
use rsigma_convert::backends::clickhouse::{
    CorrelationDisplayMode as Mode, CorrelationDisplayPolicy,
};
use serde::Serialize;
use serde_json::value::RawValue;

const MAX_BODY_BYTES: usize = 1024 * 1024;
const MAX_DISPLAY_BYTES: usize = 64 * 1024 * 1024;
const MAX_ENTRIES: usize = 1_000_000;

/// A logical reference may have no ID or an empty ID. Timestamp is in microseconds.
#[derive(Debug, Serialize)]
pub struct DisplayReference<'a> {
    pub timestamp_micros: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp_nanos: Option<i64>,
    pub id: Option<&'a str>,
}
/// Display-only originals; this is never a substitute for contribution evidence.
#[derive(Debug, Serialize)]
#[serde(tag = "mode", content = "events", rename_all = "snake_case")]
pub enum CorrelationDisplay<'a> {
    Full(Vec<&'a RawValue>),
    Refs(Vec<DisplayReference<'a>>),
}
fn text_type(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
    )
}
/// Validate even zero-row results: missing or unexpected display cannot be ignored.
pub(super) fn validate(schema: &Schema, mode: Mode) -> Result<Option<usize>, OutputError> {
    // Inactive display has no generated columns. Identically named physical
    // detection fields and correlation groups remain ordinary user data.
    if mode == Mode::None {
        return Ok(None);
    }
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| {
            matches!(
                f.name().as_str(),
                "correlation_events" | "correlation_event_refs"
            )
        })
        .collect();
    let [(index, field)] = fields.as_slice() else {
        return Err(OutputError::Display);
    };
    let expected = if mode == Mode::Full {
        "correlation_events"
    } else {
        "correlation_event_refs"
    };
    if field.name() != expected {
        return Err(OutputError::Display);
    }
    let DataType::List(item) = field.data_type() else {
        return Err(OutputError::Display);
    };
    match mode {
        Mode::Full if text_type(item.data_type()) => {}
        Mode::Refs => {
            let DataType::Struct(fields) = item.data_type() else {
                return Err(OutputError::Display);
            };
            if fields.len() != 2
                || fields[0].name() != "timestamp"
                || fields[0].data_type() != &DataType::Int64
                || fields[1].name() != "id"
                || !text_type(fields[1].data_type())
            {
                return Err(OutputError::Display);
            }
        }
        _ => return Err(OutputError::Display),
    }
    Ok(Some(*index))
}
fn text(array: &dyn Array, row: usize) -> Result<&str, OutputError> {
    if row >= array.len() || array.is_null(row) {
        return Err(OutputError::Display);
    }
    let a = array.as_any();
    let bytes = if let Some(v) = a.downcast_ref::<StringArray>() {
        v.value(row).as_bytes()
    } else if let Some(v) = a.downcast_ref::<LargeStringArray>() {
        v.value(row).as_bytes()
    } else if let Some(v) = a.downcast_ref::<BinaryArray>() {
        v.value(row)
    } else if let Some(v) = a.downcast_ref::<LargeBinaryArray>() {
        v.value(row)
    } else {
        return Err(OutputError::Display);
    };
    if bytes.len() > MAX_BODY_BYTES {
        return Err(OutputError::Limit);
    }
    std::str::from_utf8(bytes).map_err(|source| crate::alerts::AlertError::Utf8(source).into())
}
fn account(bytes: &mut usize, amount: usize) -> Result<(), OutputError> {
    *bytes = bytes.checked_add(amount).ok_or(OutputError::Limit)?;
    if *bytes > MAX_DISPLAY_BYTES {
        return Err(OutputError::Limit);
    }
    Ok(())
}
#[cfg(test)]
pub(super) fn read<'a>(
    batch: &'a RecordBatch,
    row: usize,
    policy: CorrelationDisplayPolicy,
) -> Result<Option<CorrelationDisplay<'a>>, OutputError> {
    read_unit(batch, row, policy, false)
}
pub(super) fn read_unit<'a>(
    batch: &'a RecordBatch,
    row: usize,
    policy: CorrelationDisplayPolicy,
    nanos: bool,
) -> Result<Option<CorrelationDisplay<'a>>, OutputError> {
    let Some(index) = validate(&batch.schema(), policy.mode)? else {
        return Ok(None);
    };
    let list = batch
        .column(index)
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or(OutputError::Display)?;
    if row >= list.len() || list.is_null(row) {
        return Err(OutputError::Display);
    }
    let start = usize::try_from(list.value_offsets()[row]).map_err(|_| OutputError::Display)?;
    let end = usize::try_from(list.value_offsets()[row + 1]).map_err(|_| OutputError::Display)?;
    let len = end.checked_sub(start).ok_or(OutputError::Display)?;
    if end > list.values().len() || len > policy.max_events.max(1) || len > MAX_ENTRIES {
        return Err(OutputError::Limit);
    }
    let mut bytes = 64;
    match policy.mode {
        Mode::Full => {
            let mut events = Vec::new();
            events.try_reserve_exact(len)?;
            for i in start..end {
                let original = text(list.values().as_ref(), i)?;
                account(&mut bytes, original.len() + 1)?;
                let raw: &'a RawValue = serde_json::from_str(original)?;
                if !raw.get().starts_with('{') {
                    return Err(OutputError::Display);
                }
                events.push(raw);
            }
            Ok(Some(CorrelationDisplay::Full(events)))
        }
        Mode::Refs => {
            let values = list
                .values()
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or(OutputError::Display)?;
            let timestamp = values
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or(OutputError::Display)?;
            let ids = values.column(1).as_ref();
            let mut events = Vec::new();
            events.try_reserve_exact(len)?;
            for i in start..end {
                if values.is_null(i) || timestamp.is_null(i) {
                    return Err(OutputError::Display);
                }
                let id = if ids.is_null(i) {
                    None
                } else {
                    Some(text(ids, i)?)
                };
                // Worst-case JSON escaping, plus timestamp and object framing.
                account(&mut bytes, id.map_or(0, |v| v.len() * 6) + 96)?;
                events.push(DisplayReference {
                    timestamp_micros: if nanos {
                        timestamp.value(i).div_euclid(1000)
                    } else {
                        timestamp.value(i)
                    },
                    timestamp_nanos: nanos.then(|| timestamp.value(i)),
                    id,
                });
            }
            Ok(Some(CorrelationDisplay::Refs(events)))
        }
        Mode::None => Err(OutputError::Display),
    }
}
#[cfg(test)]
mod tests;
