//! Bounded versioned hits decoded only from completion-verified results.

use crate::execution::VerifiedResult;
use arrow_array::{
    Array, BinaryArray, FixedSizeBinaryArray, Int64Array, LargeStringArray, RecordBatch,
    StringArray, TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Schema, TimeUnit};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fmt};

const MAX_TEXT_BYTES: usize = 4096;
/// UTF-8 bytes in a logical event identity, including projected ECSpect IDs.
pub const MAX_EVENT_ID_BYTES: usize = 1024;
pub(crate) const MAX_DETECTION_NAME_BYTES: usize = 256;
pub(crate) const MAX_GROUPS: usize = 32;
const MAX_GROUP_BYTES: usize = 32 * 1024;

#[derive(thiserror::Error)]
pub enum AlertError {
    #[error("invalid hit scope")]
    InvalidScope,
    #[error("invalid result profile")]
    InvalidProfile,
    #[error("verified result has no schema")]
    MissingSchema,
    #[error("required result field is missing or ambiguous")]
    MissingField,
    #[error("unsupported result field type")]
    FieldType,
    #[error("required result value is null")]
    NullField,
    #[error("hit exceeds resource limits")]
    Limit,
    #[error("invalid event identity")]
    InvalidIdentity,
    #[error("invalid UUID result")]
    Uuid(#[source] uuid::Error),
    #[error("invalid UTF-8 result")]
    Utf8(#[source] std::str::Utf8Error),
    #[error("result row is out of bounds")]
    Bounds,
    #[error("result does not belong to the selected rule")]
    RuleMismatch,
    #[error("shared detection results require the batch decoder")]
    BatchResult,
    #[error("hit cursor has already failed")]
    FailedCursor,
}
impl fmt::Debug for AlertError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Legacy hit provenance. `source` identifies the host's frozen source manifest.
/// This is not the LO occurrence or triage invocation identity contract.
#[derive(Clone, Serialize)]
pub struct HitScope {
    tenant: String,
    rule_id: String,
    revision: String,
    source: String,
    run_id: String,
    emit_from_micros: i64,
    emit_to_micros: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    emit_from_nanos: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    emit_to_nanos: Option<i64>,
}
impl HitScope {
    pub fn new(
        tenant: String,
        rule_id: String,
        revision: String,
        source: String,
        run_id: String,
        emit_from_micros: i64,
        emit_to_micros: i64,
    ) -> Result<Self, AlertError> {
        for value in [&tenant, &rule_id, &revision, &source, &run_id] {
            if value.trim().is_empty() || value.len() > 1024 || value.chars().any(char::is_control)
            {
                return Err(AlertError::InvalidScope);
            }
        }
        if emit_from_micros >= emit_to_micros {
            return Err(AlertError::InvalidScope);
        }
        Ok(Self {
            tenant,
            rule_id,
            revision,
            source,
            run_id,
            emit_from_micros,
            emit_to_micros,
            emit_from_nanos: None,
            emit_to_nanos: None,
        })
    }
    pub fn new_nanos(
        tenant: String,
        rule_id: String,
        revision: String,
        source: String,
        run_id: String,
        from: i64,
        to: i64,
    ) -> Result<Self, AlertError> {
        if from >= to {
            return Err(AlertError::InvalidScope);
        }
        let mut scope = Self::new(
            tenant,
            rule_id,
            revision,
            source,
            run_id,
            from.div_euclid(1000),
            to.div_euclid(1000) + i64::from(to.rem_euclid(1000) != 0),
        )?;
        scope.emit_from_nanos = Some(from);
        scope.emit_to_nanos = Some(to);
        Ok(scope)
    }
    pub fn is_nanoseconds(&self) -> bool {
        self.emit_from_nanos.is_some()
    }
    pub fn emit_from_micros(&self) -> i64 {
        self.emit_from_micros
    }
    pub fn emit_to_micros(&self) -> i64 {
        self.emit_to_micros
    }
    pub fn tenant(&self) -> &str {
        &self.tenant
    }
    pub fn rule_id(&self) -> &str {
        &self.rule_id
    }
    pub fn revision(&self) -> &str {
        &self.revision
    }
    pub fn source(&self) -> &str {
        &self.source
    }
    pub fn run_id(&self) -> &str {
        &self.run_id
    }
}

#[derive(Clone, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HitProfile {
    Detection {
        event_id: String,
        timestamp: String,
    },
    Correlation {
        groups: Vec<String>,
        anchor: HitAnchor,
    },
}
impl HitProfile {
    pub(crate) fn validate(&self) -> Result<(), AlertError> {
        let name = |value: &str| {
            if value.is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
                Err(AlertError::InvalidProfile)
            } else {
                Ok(())
            }
        };
        match self {
            Self::Detection {
                event_id,
                timestamp,
            } => {
                name(event_id)?;
                name(timestamp)?;
            }
            Self::Correlation { groups, anchor } => {
                if groups.len() > MAX_GROUPS {
                    return Err(AlertError::Limit);
                }
                for (i, group) in groups.iter().enumerate() {
                    name(group)?;
                    if groups.iter().take(i).any(|prior| prior == group) {
                        return Err(AlertError::InvalidProfile);
                    }
                }
                match anchor {
                    HitAnchor::Evaluation => {}
                    HitAnchor::Bucket { column } => name(column)?,
                    HitAnchor::Session { start, closed } => {
                        name(start)?;
                        name(closed)?;
                    }
                    HitAnchor::Event {
                        timestamp,
                        event_id,
                        detection,
                    } => {
                        name(timestamp)?;
                        name(event_id)?;
                        name(detection)?;
                    }
                }
            }
        }
        Ok(())
    }
}
#[derive(Clone, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HitAnchor {
    Evaluation,
    Session {
        start: String,
        closed: String,
    },
    Bucket {
        column: String,
    },
    Event {
        timestamp: String,
        event_id: String,
        detection: String,
    },
}
#[derive(Serialize)]
pub struct HitEnvelope<'a> {
    pub version: u8,
    pub key: [u8; 32],
    pub scope: &'a HitScope,
    pub event_time_micros: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_time_nanos: Option<i64>,
    pub identity: HitIdentity,
}
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HitIdentity {
    Detection {
        event_id: String,
    },
    Correlation {
        groups: BTreeMap<String, String>,
        anchor: CorrelationAnchor,
    },
}
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CorrelationAnchor {
    Session {
        start_micros: i64,
        closed_micros: i64,
    },
    Evaluation {
        as_of_micros: i64,
    },
    Bucket {
        start_micros: i64,
    },
    Event {
        time_micros: i64,
        event_id: String,
        detection: String,
    },
    SessionNanos {
        start_nanos: i64,
        closed_nanos: i64,
    },
    EvaluationNanos {
        as_of_nanos: i64,
    },
    BucketNanos {
        start_nanos: i64,
    },
    EventNanos {
        time_nanos: i64,
        event_id: String,
        detection: String,
    },
}
impl CorrelationAnchor {
    /// Domain tags 0–3 are retained microsecond identities. Tags 4–7 encode
    /// signed nanoseconds. Both occurrence and alert keys use these same bytes.
    pub(crate) fn hash_identity(&self, hash: &mut Sha256) -> Result<(), AlertError> {
        let (tag, tick) = match *self {
            Self::Evaluation { as_of_micros } => (0, as_of_micros),
            Self::Bucket { start_micros } => (1, start_micros),
            Self::Event { time_micros, .. } => (2, time_micros),
            Self::Session { start_micros, .. } => (3, start_micros),
            Self::EvaluationNanos { as_of_nanos } => (4, as_of_nanos),
            Self::BucketNanos { start_nanos } => (5, start_nanos),
            Self::EventNanos { time_nanos, .. } => (6, time_nanos),
            Self::SessionNanos { start_nanos, .. } => (7, start_nanos),
        };
        hash.update([tag]);
        hash.update(tick.to_be_bytes());
        if let Self::Event {
            event_id,
            detection,
            ..
        }
        | Self::EventNanos {
            event_id,
            detection,
            ..
        } = self
        {
            frame(hash, event_id.as_bytes())?;
            frame(hash, detection.as_bytes())?;
        }
        Ok(())
    }
}
impl fmt::Debug for HitEnvelope<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HitEnvelope([REDACTED])")
    }
}

/// Borrows the accounted result. At most one bounded hit need be materialized at
/// a time. Any error poisons the cursor; discard the whole persistence transaction.
pub struct HitCursor<'a> {
    result: &'a VerifiedResult,
    profile: &'a HitProfile,
    scope: &'a HitScope,
    batch: usize,
    row: usize,
    failed: bool,
}
pub(crate) struct DecodedRecord<'a> {
    pub(crate) hit: HitEnvelope<'a>,
    pub(crate) batch: &'a RecordBatch,
    pub(crate) row: usize,
}
pub fn decode_verified<'a>(
    result: &'a VerifiedResult,
    profile: &'a HitProfile,
    scope: &'a HitScope,
) -> Result<HitCursor<'a>, AlertError> {
    if result.is_detection_batch() {
        return Err(AlertError::BatchResult);
    }
    if result.rule_id() != scope.rule_id {
        return Err(AlertError::RuleMismatch);
    }
    validate_schema_unit(
        result.schema().ok_or(AlertError::MissingSchema)?,
        profile,
        scope.is_nanoseconds(),
    )?;
    Ok(HitCursor {
        result,
        profile,
        scope,
        batch: 0,
        row: 0,
        failed: false,
    })
}
impl<'a> HitCursor<'a> {
    pub fn next_hit(&mut self) -> Result<Option<HitEnvelope<'a>>, AlertError> {
        Ok(self.next_record()?.map(|record| record.hit))
    }
    pub(crate) fn next_record(&mut self) -> Result<Option<DecodedRecord<'a>>, AlertError> {
        if self.failed {
            return Err(AlertError::FailedCursor);
        }
        let next = self.advance();
        if next.is_err() {
            self.failed = true;
        }
        next
    }
    fn advance(&mut self) -> Result<Option<DecodedRecord<'a>>, AlertError> {
        while let Some(batch) = self.result.batches().get(self.batch) {
            if self.row == batch.num_rows() {
                self.batch = self.batch.checked_add(1).ok_or(AlertError::Bounds)?;
                self.row = 0;
                continue;
            }
            let row = self.row;
            self.row = self.row.checked_add(1).ok_or(AlertError::Bounds)?;
            if let Some(hit) = decode_row(batch, row, self.profile, self.scope)? {
                return Ok(Some(DecodedRecord { hit, batch, row }));
            }
        }
        Ok(None)
    }
}

fn field<'a>(schema: &'a Schema, name: &str) -> Result<&'a arrow_schema::Field, AlertError> {
    if name.is_empty() || name.len() > 128 || name.chars().any(char::is_control) {
        return Err(AlertError::InvalidProfile);
    }
    let mut matches = schema.fields().iter().filter(|f| f.name() == name);
    let field = matches.next().ok_or(AlertError::MissingField)?;
    if matches.next().is_some() {
        return Err(AlertError::MissingField);
    }
    Ok(field)
}
fn text_type(ty: &DataType) -> bool {
    matches!(ty, DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary)
}
fn identity_field(schema: &Schema, name: &str) -> Result<(), AlertError> {
    let field = field(schema, name)?;
    if text_type(field.data_type())
        || (field.data_type() == &DataType::FixedSizeBinary(16)
            && field
                .metadata()
                .get("ARROW:extension:name")
                .is_some_and(|v| v == "arrow.uuid"))
    {
        Ok(())
    } else {
        Err(AlertError::FieldType)
    }
}
fn time_field(schema: &Schema, name: &str, nanos: bool) -> Result<(), AlertError> {
    if matches!(
        field(schema, name)?.data_type(),
        DataType::Timestamp(unit, Some(_)) if *unit == if nanos {TimeUnit::Nanosecond} else {TimeUnit::Microsecond}
    ) {
        Ok(())
    } else {
        Err(AlertError::FieldType)
    }
}
#[cfg(test)]
pub(crate) fn validate_schema(schema: &Schema, profile: &HitProfile) -> Result<(), AlertError> {
    validate_schema_unit(schema, profile, false)
}
pub(crate) fn validate_schema_unit(
    schema: &Schema,
    profile: &HitProfile,
    nanos: bool,
) -> Result<(), AlertError> {
    profile.validate()?;
    match profile {
        HitProfile::Detection {
            event_id,
            timestamp,
        } => {
            identity_field(schema, event_id)?;
            time_field(schema, timestamp, nanos)?;
        }
        HitProfile::Correlation { groups, anchor } => {
            if groups.len() > MAX_GROUPS {
                return Err(AlertError::Limit);
            }
            for (index, group) in groups.iter().enumerate() {
                if groups.iter().take(index).any(|earlier| earlier == group) {
                    return Err(AlertError::InvalidProfile);
                }
                if !text_type(field(schema, group)?.data_type()) {
                    return Err(AlertError::FieldType);
                }
            }
            match anchor {
                HitAnchor::Evaluation => {}
                HitAnchor::Session { start, closed } => {
                    time_field(schema, start, nanos)?;
                    if field(schema, closed)?.data_type() != &DataType::Int64 {
                        return Err(AlertError::FieldType);
                    }
                }
                HitAnchor::Bucket { column } => {
                    if field(schema, column)?.data_type() != &DataType::Int64 {
                        return Err(AlertError::FieldType);
                    }
                }
                HitAnchor::Event {
                    timestamp,
                    event_id,
                    detection,
                } => {
                    time_field(schema, timestamp, nanos)?;
                    identity_field(schema, event_id)?;
                    if !text_type(field(schema, detection)?.data_type()) {
                        return Err(AlertError::FieldType);
                    }
                }
            }
        }
    }
    Ok(())
}
fn array<'a>(batch: &'a RecordBatch, name: &str, row: usize) -> Result<&'a dyn Array, AlertError> {
    let array = batch.column_by_name(name).ok_or(AlertError::MissingField)?;
    if row >= array.len() {
        return Err(AlertError::Bounds);
    }
    if array.is_null(row) {
        return Err(AlertError::NullField);
    }
    Ok(array.as_ref())
}
fn text(batch: &RecordBatch, name: &str, row: usize) -> Result<String, AlertError> {
    Ok(text_value(batch, name, row)?.to_owned())
}
fn text_value<'a>(batch: &'a RecordBatch, name: &str, row: usize) -> Result<&'a str, AlertError> {
    let array = array(batch, name, row)?;
    let value = if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
        array.value(row)
    } else if let Some(array) = array.as_any().downcast_ref::<LargeStringArray>() {
        array.value(row)
    } else if let Some(array) = array.as_any().downcast_ref::<BinaryArray>() {
        std::str::from_utf8(array.value(row)).map_err(AlertError::Utf8)?
    } else {
        return Err(AlertError::FieldType);
    };
    if value.len() > MAX_TEXT_BYTES {
        return Err(AlertError::Limit);
    }
    Ok(value)
}
fn identity(
    batch: &RecordBatch,
    name: &str,
    row: usize,
    limit: usize,
) -> Result<String, AlertError> {
    let array = array(batch, name, row)?;
    if let Some(array) = array.as_any().downcast_ref::<FixedSizeBinaryArray>() {
        return Ok(uuid::Uuid::from_slice(array.value(row))
            .map_err(AlertError::Uuid)?
            .to_string());
    }
    let value = text_value(batch, name, row)?;
    if value.is_empty() || value.len() > limit {
        return Err(AlertError::InvalidIdentity);
    }
    Ok(value.to_owned())
}
pub(crate) fn timestamp(
    batch: &RecordBatch,
    name: &str,
    row: usize,
    nanos: bool,
) -> Result<i64, AlertError> {
    if nanos {
        return Ok(array(batch, name, row)?
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .ok_or(AlertError::FieldType)?
            .value(row));
    }
    Ok(array(batch, name, row)?
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or(AlertError::FieldType)?
        .value(row))
}
fn frame(hash: &mut Sha256, value: &[u8]) -> Result<(), AlertError> {
    let len = u64::try_from(value.len()).map_err(|_| AlertError::Limit)?;
    hash.update(len.to_be_bytes());
    hash.update(value);
    Ok(())
}
fn alert_key(scope: &HitScope, identity: &HitIdentity) -> Result<[u8; 32], AlertError> {
    let mut hash = Sha256::new();
    hash.update(b"rsigma-alert-key-v1");
    for value in [&scope.tenant, &scope.rule_id, &scope.revision] {
        frame(&mut hash, value.as_bytes())?;
    }
    match identity {
        HitIdentity::Detection { event_id } => {
            hash.update([0]);
            frame(&mut hash, event_id.as_bytes())?;
        }
        HitIdentity::Correlation { groups, anchor } => {
            hash.update([1]);
            hash.update(
                u64::try_from(groups.len())
                    .map_err(|_| AlertError::Limit)?
                    .to_be_bytes(),
            );
            for (key, value) in groups {
                frame(&mut hash, key.as_bytes())?;
                frame(&mut hash, value.as_bytes())?;
            }
            anchor.hash_identity(&mut hash)?;
        }
    }
    Ok(hash.finalize().into())
}
pub(crate) fn decode_row<'a>(
    batch: &RecordBatch,
    row: usize,
    profile: &HitProfile,
    scope: &'a HitScope,
) -> Result<Option<HitEnvelope<'a>>, AlertError> {
    let nanos = scope.is_nanoseconds();
    validate_schema_unit(&batch.schema(), profile, nanos)?;
    let from = scope.emit_from_nanos.unwrap_or(scope.emit_from_micros);
    let to = scope.emit_to_nanos.unwrap_or(scope.emit_to_micros);
    if row >= batch.num_rows() {
        return Err(AlertError::Bounds);
    }
    let (identity, ticks, filter_time) = match profile {
        HitProfile::Detection {
            event_id,
            timestamp: column,
        } => (
            HitIdentity::Detection {
                event_id: identity(batch, event_id, row, MAX_EVENT_ID_BYTES)?,
            },
            timestamp(batch, column, row, nanos)?,
            true,
        ),
        HitProfile::Correlation { groups, anchor } => {
            let mut values = BTreeMap::new();
            let mut bytes = 0_usize;
            for group in groups {
                let value = text(batch, group, row)?;
                bytes = bytes
                    .checked_add(group.len())
                    .and_then(|n| n.checked_add(value.len()))
                    .ok_or(AlertError::Limit)?;
                if bytes > MAX_GROUP_BYTES {
                    return Err(AlertError::Limit);
                }
                values.insert(group.clone(), value);
            }
            let (anchor, time, filter) = match anchor {
                HitAnchor::Evaluation => {
                    let time = to.checked_sub(1).ok_or(AlertError::InvalidScope)?;
                    (
                        if nanos {
                            CorrelationAnchor::EvaluationNanos { as_of_nanos: time }
                        } else {
                            CorrelationAnchor::Evaluation { as_of_micros: time }
                        },
                        time,
                        false,
                    )
                }
                HitAnchor::Session { start, closed } => {
                    let start_micros = timestamp(batch, start, row, nanos)?;
                    let closed_micros = array(batch, closed, row)?
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or(AlertError::FieldType)?
                        .value(row);
                    if closed_micros <= start_micros {
                        return Err(AlertError::InvalidScope);
                    }
                    (
                        if nanos {
                            CorrelationAnchor::SessionNanos {
                                start_nanos: start_micros,
                                closed_nanos: closed_micros,
                            }
                        } else {
                            CorrelationAnchor::Session {
                                start_micros,
                                closed_micros,
                            }
                        },
                        closed_micros,
                        true,
                    )
                }
                HitAnchor::Bucket { column } => {
                    let time = array(batch, column, row)?
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or(AlertError::FieldType)?
                        .value(row);
                    (
                        if nanos {
                            CorrelationAnchor::BucketNanos { start_nanos: time }
                        } else {
                            CorrelationAnchor::Bucket { start_micros: time }
                        },
                        time,
                        false,
                    )
                }
                HitAnchor::Event {
                    timestamp: column,
                    event_id,
                    detection,
                } => {
                    let time = timestamp(batch, column, row, nanos)?;
                    let event_id = identity(batch, event_id, row, MAX_EVENT_ID_BYTES)?;
                    let detection = identity(batch, detection, row, MAX_DETECTION_NAME_BYTES)?;
                    (
                        if nanos {
                            CorrelationAnchor::EventNanos {
                                time_nanos: time,
                                event_id,
                                detection,
                            }
                        } else {
                            CorrelationAnchor::Event {
                                time_micros: time,
                                event_id,
                                detection,
                            }
                        },
                        time,
                        true,
                    )
                }
            };
            (
                HitIdentity::Correlation {
                    groups: values,
                    anchor,
                },
                time,
                filter,
            )
        }
    };
    if filter_time && !(from..to).contains(&ticks) {
        return Ok(None);
    }
    let key = alert_key(scope, &identity)?;
    Ok(Some(HitEnvelope {
        version: if nanos { 2 } else { 1 },
        key,
        scope,
        event_time_micros: if nanos { ticks.div_euclid(1000) } else { ticks },
        event_time_nanos: nanos.then_some(ticks),
        identity,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        ArrayRef, FixedSizeBinaryArray, RecordBatch, StringArray, TimestampMicrosecondArray,
        TimestampNanosecondArray,
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use std::{collections::HashMap, sync::Arc};

    #[derive(Debug, thiserror::Error)]
    enum TestError {
        #[error(transparent)]
        Alert(#[from] AlertError),
        #[error(transparent)]
        Arrow(#[from] arrow_schema::ArrowError),
        #[error(transparent)]
        Uuid(#[from] uuid::Error),
        #[error("missing test hit")]
        Missing,
    }
    fn scope(source: &str, run: &str) -> Result<HitScope, AlertError> {
        HitScope::new(
            "team-a".into(),
            "rule-1".into(),
            "revision-1".into(),
            source.into(),
            run.into(),
            0,
            100,
        )
    }
    fn detection() -> Result<RecordBatch, TestError> {
        let id = uuid::Uuid::parse_str("00112233-4455-6677-8899-aabbccddeeff")?;
        let ids = FixedSizeBinaryArray::try_from_iter([id.as_bytes().as_slice()].into_iter())?;
        let schema = Schema::new(vec![
            Field::new("event_id", DataType::FixedSizeBinary(16), false).with_metadata(
                HashMap::from([("ARROW:extension:name".into(), "arrow.uuid".into())]),
            ),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
        ]);
        Ok(RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(ids),
                Arc::new(TimestampMicrosecondArray::from(vec![50]).with_timezone("UTC")),
            ],
        )?)
    }
    #[test]
    fn nanosecond_scope_excludes_its_upper_bound_and_floors_before_epoch() -> Result<(), TestError>
    {
        let scope = HitScope::new_nanos(
            "team-a".into(),
            "rule-1".into(),
            "revision-1".into(),
            "snapshot".into(),
            "run".into(),
            -1,
            0,
        )?;
        let profile = HitProfile::Detection {
            event_id: "event_id".into(),
            timestamp: "ts".into(),
        };
        let batch = RecordBatch::try_from_iter(vec![
            (
                "event_id",
                Arc::new(StringArray::from(vec!["before", "epoch"])) as ArrayRef,
            ),
            (
                "ts",
                Arc::new(TimestampNanosecondArray::from(vec![-1, 0]).with_timezone("UTC"))
                    as ArrayRef,
            ),
        ])?;
        let hit = decode_row(&batch, 0, &profile, &scope)?.ok_or(TestError::Missing)?;
        assert_eq!(
            (hit.version, hit.event_time_micros, hit.event_time_nanos),
            (2, -1, Some(-1))
        );
        assert!(decode_row(&batch, 1, &profile, &scope)?.is_none());
        assert!(matches!(
            decode_row(&detection()?, 0, &profile, &scope),
            Err(AlertError::FieldType)
        ));
        Ok(())
    }
    #[test]
    fn ecspect_identity_decodes_with_a_bounded_utf8_byte_limit() -> Result<(), TestError> {
        let profile = HitProfile::Detection {
            event_id: "event_id".into(),
            timestamp: "ts".into(),
        };
        let scope = scope("retained", "run")?;
        let projected = format!(
            "{}:{}:{}",
            "61".repeat(128),
            "62".repeat(128),
            "63".repeat(128)
        );
        assert_eq!(projected.len(), 770);
        for id in [projected, "é".repeat(512), "é".repeat(513)] {
            let batch = RecordBatch::try_from_iter(vec![
                (
                    "event_id",
                    Arc::new(StringArray::from(vec![id.as_str()])) as ArrayRef,
                ),
                (
                    "ts",
                    Arc::new(TimestampMicrosecondArray::from(vec![50]).with_timezone("UTC"))
                        as ArrayRef,
                ),
            ])?;
            let hit = decode_row(&batch, 0, &profile, &scope);
            if id.len() <= 1024 {
                let hit = hit?.ok_or(TestError::Missing)?;
                assert!(
                    matches!(hit.identity, HitIdentity::Detection { event_id } if event_id == id)
                );
            } else {
                assert!(matches!(hit, Err(AlertError::InvalidIdentity)));
            }
        }
        Ok(())
    }
    #[test]
    fn detection_key_ignores_run_and_tier_but_includes_tenant_and_revision() -> Result<(), TestError>
    {
        let batch = detection()?;
        let profile = HitProfile::Detection {
            event_id: "event_id".into(),
            timestamp: "ts".into(),
        };
        let hot = scope("hot-snapshot", "run-a")?;
        let cold = scope("cold-snapshot", "run-b")?;
        let a = decode_row(&batch, 0, &profile, &hot)?.ok_or(TestError::Missing)?;
        let b = decode_row(&batch, 0, &profile, &cold)?.ok_or(TestError::Missing)?;
        assert_eq!(a.key, b.key);
        assert!(
            matches!(&a.identity, HitIdentity::Detection { event_id } if event_id == "00112233-4455-6677-8899-aabbccddeeff")
        );
        let other = HitScope::new(
            "team-b".into(),
            "rule-1".into(),
            "revision-1".into(),
            "hot".into(),
            "run".into(),
            0,
            100,
        )?;
        assert_ne!(
            a.key,
            decode_row(&batch, 0, &profile, &other)?
                .ok_or(TestError::Missing)?
                .key
        );
        let revision = HitScope::new(
            "team-a".into(),
            "rule-1".into(),
            "revision-2".into(),
            "hot".into(),
            "run".into(),
            0,
            100,
        )?;
        assert_ne!(
            a.key,
            decode_row(&batch, 0, &profile, &revision)?
                .ok_or(TestError::Missing)?
                .key
        );
        Ok(())
    }
    #[test]
    fn correlation_keys_canonicalize_groups_and_separate_windows() -> Result<(), TestError> {
        let batch = RecordBatch::try_from_iter(vec![
            ("a", Arc::new(StringArray::from(vec!["bc"])) as ArrayRef),
            ("ab", Arc::new(StringArray::from(vec!["c"])) as ArrayRef),
        ])?;
        let scope = scope("source", "run")?;
        let profile = |groups| HitProfile::Correlation {
            groups,
            anchor: HitAnchor::Evaluation,
        };
        let a = decode_row(&batch, 0, &profile(vec!["a".into(), "ab".into()]), &scope)?
            .ok_or(TestError::Missing)?;
        let b = decode_row(&batch, 0, &profile(vec!["ab".into(), "a".into()]), &scope)?
            .ok_or(TestError::Missing)?;
        assert_eq!(a.key, b.key);
        let c =
            decode_row(&batch, 0, &profile(vec!["a".into()]), &scope)?.ok_or(TestError::Missing)?;
        let d = decode_row(&batch, 0, &profile(vec!["ab".into()]), &scope)?
            .ok_or(TestError::Missing)?;
        assert_ne!(c.key, d.key); // no concatenation ambiguity: a+bc != ab+c
        let next = HitScope::new(
            "team-a".into(),
            "rule-1".into(),
            "revision-1".into(),
            "source".into(),
            "run".into(),
            100,
            200,
        )?;
        assert_ne!(
            a.key,
            decode_row(&batch, 0, &profile(vec!["a".into(), "ab".into()]), &next)?
                .ok_or(TestError::Missing)?
                .key
        );
        Ok(())
    }
    #[test]
    fn invalid_schema_nulls_and_oversized_groups_are_typed_errors() -> Result<(), TestError> {
        let scope = scope("source", "run")?;
        let profile = HitProfile::Correlation {
            groups: vec!["g".into()],
            anchor: HitAnchor::Evaluation,
        };
        let nulls = RecordBatch::try_from_iter(vec![(
            "g",
            Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
        )])?;
        assert!(matches!(
            decode_row(&nulls, 0, &profile, &scope),
            Err(AlertError::NullField)
        ));
        let large = "x".repeat(MAX_TEXT_BYTES + 1);
        let batch = RecordBatch::try_from_iter(vec![(
            "g",
            Arc::new(StringArray::from(vec![large.as_str()])) as ArrayRef,
        )])?;
        assert!(matches!(
            decode_row(&batch, 0, &profile, &scope),
            Err(AlertError::Limit)
        ));
        assert!(matches!(
            validate_schema(&Schema::empty(), &profile),
            Err(AlertError::MissingField)
        ));
        let duplicate = HitProfile::Correlation {
            groups: vec!["g".into(), "g".into()],
            anchor: HitAnchor::Evaluation,
        };
        assert!(matches!(
            validate_schema(&batch.schema(), &duplicate),
            Err(AlertError::InvalidProfile)
        ));
        assert!(matches!(
            HitScope::new(
                "".into(),
                "r".into(),
                "v".into(),
                "s".into(),
                "n".into(),
                0,
                100
            ),
            Err(AlertError::InvalidScope)
        ));
        Ok(())
    }
    #[test]
    fn correlation_bucket_and_event_anchors_keep_distinct_identities() -> Result<(), TestError> {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "group",
                Arc::new(StringArray::from(vec!["g", "g"])) as ArrayRef,
            ),
            (
                "event",
                Arc::new(StringArray::from(vec!["e", "e"])) as ArrayRef,
            ),
            (
                "rule",
                Arc::new(StringArray::from(vec!["detection-a", "detection-b"])) as ArrayRef,
            ),
            (
                "ts",
                Arc::new(TimestampMicrosecondArray::from(vec![50, 50]).with_timezone("UTC"))
                    as ArrayRef,
            ),
            ("bucket", Arc::new(Int64Array::from(vec![0, 0])) as ArrayRef),
        ])?;
        let scope = scope("source", "run")?;
        let bucket = HitProfile::Correlation {
            groups: vec!["group".into()],
            anchor: HitAnchor::Bucket {
                column: "bucket".into(),
            },
        };
        let event = HitProfile::Correlation {
            groups: vec!["group".into()],
            anchor: HitAnchor::Event {
                timestamp: "ts".into(),
                event_id: "event".into(),
                detection: "rule".into(),
            },
        };
        let a = decode_row(&batch, 0, &bucket, &scope)?.ok_or(TestError::Missing)?;
        assert_eq!(
            a.key,
            decode_row(&batch, 1, &bucket, &scope)?
                .ok_or(TestError::Missing)?
                .key
        );
        let b = decode_row(&batch, 0, &event, &scope)?.ok_or(TestError::Missing)?;
        assert_ne!(a.key, b.key);
        assert_ne!(
            b.key,
            decode_row(&batch, 1, &event, &scope)?
                .ok_or(TestError::Missing)?
                .key
        );
        Ok(())
    }
    #[test]
    fn completed_session_anchor_uses_start_identity_and_completion_interval()
    -> Result<(), TestError> {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "start",
                Arc::new(TimestampMicrosecondArray::from(vec![5, 5, 6]).with_timezone("UTC"))
                    as ArrayRef,
            ),
            (
                "closed",
                Arc::new(Int64Array::from(vec![50, 60, 100])) as ArrayRef,
            ),
        ])?;
        let profile = HitProfile::Correlation {
            groups: vec![],
            anchor: HitAnchor::Session {
                start: "start".into(),
                closed: "closed".into(),
            },
        };
        let scope = scope("source", "run")?;
        validate_schema(&batch.schema(), &profile)?;
        let a = decode_row(&batch, 0, &profile, &scope)?.ok_or(TestError::Missing)?;
        let b = decode_row(&batch, 1, &profile, &scope)?.ok_or(TestError::Missing)?;
        assert_eq!(a.key, b.key);
        assert_eq!(a.event_time_micros, 50);
        assert!(decode_row(&batch, 2, &profile, &scope)?.is_none());
        Ok(())
    }
    #[test]
    fn half_open_emission_bounds_exclude_lookback_and_future_hits() -> Result<(), TestError> {
        let batch = detection()?;
        let profile = HitProfile::Detection {
            event_id: "event_id".into(),
            timestamp: "ts".into(),
        };
        for (from, to, expected) in [(50, 51, true), (0, 50, false), (51, 100, false)] {
            let scope = HitScope::new(
                "t".into(),
                "r".into(),
                "v".into(),
                "s".into(),
                "n".into(),
                from,
                to,
            )?;
            assert_eq!(decode_row(&batch, 0, &profile, &scope)?.is_some(), expected);
        }
        Ok(())
    }
}
