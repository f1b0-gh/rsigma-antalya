use super::contributions::Contributions;
use super::*;
use crate::{
    alerts::{HitCursor, HitEnvelope, decode_verified},
    execution::VerifiedResult,
};
use antalya_rs::RecoveryReceipt;
use arrow_array::{Array, Float64Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use rsigma_parser::CorrelationType;
pub(super) mod batch;
#[cfg(test)]
mod tests;

impl MatchRun {
    /// Decode only the exact verified attempt whose receipt LO retained before
    /// dispatch. Successful decoding does not establish durable output acceptance.
    pub fn decode<'a>(
        &'a self,
        result: &'a VerifiedResult,
        retained: &RecoveryReceipt,
    ) -> Result<OccurrenceCursor<'a>, OutputError> {
        let actual = result.recovery_receipt();
        if self.batch_member
            || result.fingerprint() != &self.fingerprint
            || result.rule_id() != self.scope.rule_id()
            || result.receipt_id() != self.authorization_receipt
            || actual.query_id() != self.query_id
            || actual.principal() != self.principal
            || actual.query_id() != retained.query_id()
            || actual.marker() != retained.marker()
            || actual.endpoint() != retained.endpoint()
            || actual.principal() != retained.principal()
        {
            return Err(OutputError::Receipt);
        }
        let hits = decode_verified(result, &self.profile, &self.scope)?;
        if let Some(metric) = self.metric {
            let schema = result.schema().ok_or(AlertError::MissingSchema)?;
            match self.output {
                crate::CorrelationOutput::WindowAggregates => {
                    validate_metric(schema, metric, self.scope.is_nanoseconds())?
                }
                crate::CorrelationOutput::Events => {
                    event_metric_index(schema)?;
                }
            }
        }
        if let Some(schema) = result.schema() {
            super::display::validate(schema, self.display.mode)?;
        }
        Ok(OccurrenceCursor {
            run: self,
            result,
            hits,
            exhausted: false,
            failed: false,
            matches: 0,
        })
    }
}

/// One bounded decoded row at a time, borrowing its accounted result owner.
pub struct OccurrenceCursor<'a> {
    run: &'a MatchRun,
    result: &'a VerifiedResult,
    hits: HitCursor<'a>,
    exhausted: bool,
    failed: bool,
    matches: u64,
}
impl<'a> OccurrenceCursor<'a> {
    pub fn next_draft(&mut self) -> Result<Option<OccurrenceDraft<'a>>, OutputError> {
        if self.failed {
            return Err(OutputError::Incomplete);
        }
        let next = self.advance();
        if next.is_err() {
            self.failed = true;
        }
        next
    }
    fn advance(&mut self) -> Result<Option<OccurrenceDraft<'a>>, OutputError> {
        let Some(record) = self.hits.next_record()? else {
            self.exhausted = true;
            return Ok(None);
        };
        let id = self.run.occurrence_id(&record.hit.identity)?;
        let aggregate = self
            .run
            .metric
            .map(|metric| match self.run.output {
                crate::CorrelationOutput::WindowAggregates => read_aggregate(
                    record.batch,
                    record.row,
                    metric,
                    self.run.scope.is_nanoseconds(),
                ),
                crate::CorrelationOutput::Events => {
                    read_event_aggregate(record.batch, record.row, metric)
                }
            })
            .transpose()?;
        let contributions = self
            .run
            .metric
            .map(|_| Contributions::read(record.batch, record.row))
            .transpose()?;
        let display = super::display::read_unit(
            record.batch,
            record.row,
            self.run.display,
            self.run.scope.is_nanoseconds(),
        )?;
        self.matches = self.matches.checked_add(1).ok_or(OutputError::Limit)?;
        Ok(Some(OccurrenceDraft {
            run: self.run,
            hit: record.hit,
            id,
            aggregate,
            contributions,
            display,
        }))
    }
    /// Summary of successful query completion and complete decoding, including
    /// zero matches. LO must still account for every emitted envelope/reference
    /// and downstream obligation before advancing progress. This is not triage
    /// completion or a durable acceptance receipt.
    pub fn completion(&self) -> Result<OutputCompletion<'a>, OutputError> {
        if self.failed || !self.exhausted {
            return Err(OutputError::Incomplete);
        }
        let receipt = self.result.recovery_receipt();
        Ok(OutputCompletion {
            version: 1,
            logical_run: self.run.scope.run_id(),
            tenant: self.run.scope.tenant(),
            intent_digest: self.run.intent_digest()?,
            query_id: receipt.query_id(),
            marker: receipt.marker(),
            endpoint: receipt.endpoint(),
            principal: receipt.principal(),
            matches: self.matches,
            result_rows: self.result.rows(),
        })
    }
}

/// A decoded match which still needs a scoped retained evidence reference.
pub struct OccurrenceDraft<'a> {
    run: &'a MatchRun,
    hit: HitEnvelope<'a>,
    id: OccurrenceId,
    aggregate: Option<Aggregate>,
    contributions: Option<Contributions<'a>>,
    display: Option<CorrelationDisplay<'a>>,
}
impl<'a> OccurrenceDraft<'a> {
    /// Display originals or references, separately from complete evidence.
    pub fn display(&self) -> Option<&CorrelationDisplay<'a>> {
        self.display.as_ref()
    }
    pub fn id(&self) -> OccurrenceId {
        self.id
    }
    pub fn identity(&self) -> &HitIdentity {
        &self.hit.identity
    }
    pub fn evidence_scope(&self) -> EvidenceScope<'a> {
        EvidenceScope {
            tenant: self.run.scope.tenant(),
            source: self.run.scope.source(),
            logical_run: self.run.scope.run_id(),
            occurrence: self.id,
        }
    }
    /// Exact contribution content borrowed from the verified correlation row.
    /// Detection occurrences instead reference their original retained event.
    pub fn contribution_manifest(&self) -> Option<ContributionManifest<'a>> {
        self.contributions.map(|events| {
            ContributionManifest::with_unit(
                self.evidence_scope(),
                events,
                self.hit.event_time_nanos.is_some(),
            )
        })
    }
    /// Checks scope, kind and, for correlations, the digest, length and event
    /// count of the exact contribution manifest. The LO host must authenticate
    /// the evidence store, verify retention and durably accept the reference.
    /// Content metadata alone does not prove publication or acceptance.
    pub fn attach(self, evidence: EvidenceRef<'a>) -> Result<MatchEnvelope<'a>, OutputError> {
        if evidence.scope != self.evidence_scope()
            || !matches!(
                (&self.hit.identity, evidence.kind),
                (HitIdentity::Detection { .. }, EvidenceKind::Event)
                    | (
                        HitIdentity::Correlation { .. },
                        EvidenceKind::Contributions { .. }
                    )
            )
        {
            return Err(OutputError::Evidence);
        }
        if let Some(manifest) = self.contribution_manifest() {
            let actual = manifest.digest()?;
            if evidence.digest != actual.digest()
                || evidence.bytes != actual.bytes()
                || !matches!(evidence.kind, EvidenceKind::Contributions { events } if events == actual.events())
            {
                return Err(OutputError::Evidence);
            }
        }
        Ok(MatchEnvelope {
            version: self.hit.version,
            occurrence: self.id,
            scope: &self.run.scope,
            dataset: &self.run.dataset,
            intent_digest: self.run.intent_digest()?,
            rule_bundle_digest: &self.run.rule_bundle_digest,
            contracts: self.run.contracts,
            event_time_micros: self.hit.event_time_micros,
            event_time_nanos: self.hit.event_time_nanos,
            identity: self.hit.identity,
            aggregate: self.aggregate,
            display: self.display,
            evidence,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
pub struct EvidenceScope<'a> {
    pub tenant: &'a str,
    pub source: &'a str,
    pub logical_run: &'a str,
    pub occurrence: OccurrenceId,
}
#[derive(Clone, Copy, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EvidenceKind {
    Event,
    Contributions { events: u64 },
}
/// Bounded metadata about an external retained object; never its full contents.
#[derive(Serialize)]
pub struct EvidenceRef<'a> {
    scope: EvidenceScope<'a>,
    locator: &'a str,
    digest: [u8; 32],
    bytes: u64,
    kind: EvidenceKind,
}
impl<'a> EvidenceRef<'a> {
    pub fn new(
        scope: EvidenceScope<'a>,
        locator: &'a str,
        digest: [u8; 32],
        bytes: u64,
        kind: EvidenceKind,
    ) -> Result<Self, OutputError> {
        for value in [scope.tenant, scope.source, scope.logical_run, locator] {
            label(value)?;
        }
        if !(1..=64 * 1024 * 1024).contains(&bytes)
            || matches!(kind, EvidenceKind::Contributions { events } if !(1..=1_000_000).contains(&events))
        {
            return Err(OutputError::Limit);
        }
        Ok(Self {
            scope,
            locator,
            digest,
            bytes,
            kind,
        })
    }
}

/// Uncommitted versioned match. The run descriptor retains the complete source
/// manifest/snapshots once; scope.source and intent_digest bind this occurrence
/// to it. Analyst status and triage invocation identity are deliberately absent.
#[derive(Serialize)]
pub struct MatchEnvelope<'a> {
    version: u8,
    occurrence: OccurrenceId,
    scope: &'a HitScope,
    dataset: &'a str,
    intent_digest: [u8; 32],
    rule_bundle_digest: &'a [u8; 32],
    contracts: Option<ContractBinding>,
    event_time_micros: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    event_time_nanos: Option<i64>,
    identity: HitIdentity,
    aggregate: Option<Aggregate>,
    evidence: EvidenceRef<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    display: Option<CorrelationDisplay<'a>>,
}
#[derive(Serialize)]
pub struct OutputCompletion<'a> {
    version: u8,
    logical_run: &'a str,
    tenant: &'a str,
    intent_digest: [u8; 32],
    query_id: &'a str,
    marker: &'a str,
    endpoint: &'a str,
    principal: &'a str,
    matches: u64,
    result_rows: u64,
}
#[derive(Serialize)]
struct Aggregate {
    kind: CorrelationType,
    value: Number,
    #[serde(skip_serializing_if = "Option::is_none")]
    first_seen_micros: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_seen_micros: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    first_seen_nanos: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_seen_nanos: Option<i64>,
}
#[derive(Serialize)]
#[serde(untagged)]
enum Number {
    Count(u64),
    Scalar(f64),
    Special(NonFinite),
}
#[derive(Serialize)]
enum NonFinite {
    #[serde(rename = "Infinity")]
    PositiveInfinity,
    #[serde(rename = "-Infinity")]
    NegativeInfinity,
    NaN,
}

fn metric_column(metric: CorrelationType) -> (&'static str, DataType) {
    use CorrelationType::*;
    match metric {
        EventCount => ("event_count", DataType::UInt64),
        ValueCount => ("value_count", DataType::UInt64),
        Temporal | TemporalOrdered => ("distinct_rules", DataType::UInt64),
        ValueSum => ("value_sum", DataType::Float64),
        ValueAvg => ("value_avg", DataType::Float64),
        ValuePercentile | ValueMedian => ("pct_value", DataType::Float64),
    }
}
fn metric_index(schema: &Schema, metric: CorrelationType) -> Result<usize, OutputError> {
    let (name, ty) = metric_column(metric);
    let (index, field) = unique_field(schema, name)?;
    if field.data_type() != &ty {
        return Err(AlertError::FieldType.into());
    }
    Ok(index)
}
fn unique_field<'a>(schema: &'a Schema, name: &str) -> Result<(usize, &'a Field), OutputError> {
    let mut fields = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| field.name() == name);
    let (index, field) = fields.next().ok_or(AlertError::MissingField)?;
    if fields.next().is_some() {
        return Err(AlertError::MissingField.into());
    }
    Ok((index, field))
}
fn temporal(metric: CorrelationType) -> bool {
    matches!(
        metric,
        CorrelationType::Temporal | CorrelationType::TemporalOrdered
    )
}
fn validate_metric(
    schema: &Schema,
    metric: CorrelationType,
    nanos: bool,
) -> Result<(), OutputError> {
    metric_index(schema, metric)?;
    if temporal(metric) {
        for name in ["first_seen", "last_seen"] {
            if !matches!(
                unique_field(schema, name)?.1.data_type(),
                DataType::Timestamp(unit, Some(_)) if *unit == if nanos {TimeUnit::Nanosecond} else {TimeUnit::Microsecond}
            ) {
                return Err(AlertError::FieldType.into());
            }
        }
    }
    Ok(())
}
fn read_aggregate(
    batch: &RecordBatch,
    row: usize,
    metric: CorrelationType,
    nanos: bool,
) -> Result<Aggregate, OutputError> {
    validate_metric(&batch.schema(), metric, nanos)?;
    let index = metric_index(&batch.schema(), metric)?;
    let column = batch.columns().get(index).ok_or(AlertError::MissingField)?;
    if row >= column.len() {
        return Err(AlertError::Bounds.into());
    }
    if column.is_null(row) {
        return Err(AlertError::NullField.into());
    }
    let value = if let Some(array) = column.as_any().downcast_ref::<UInt64Array>() {
        Number::Count(array.value(row))
    } else {
        let value = column
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or(AlertError::FieldType)?
            .value(row);
        if value.is_nan() {
            Number::Special(NonFinite::NaN)
        } else if value == f64::INFINITY {
            Number::Special(NonFinite::PositiveInfinity)
        } else if value == f64::NEG_INFINITY {
            Number::Special(NonFinite::NegativeInfinity)
        } else {
            Number::Scalar(value)
        }
    };
    let (first_seen, last_seen) = if temporal(metric) {
        let first = crate::alerts::timestamp(batch, "first_seen", row, nanos)?;
        let last = crate::alerts::timestamp(batch, "last_seen", row, nanos)?;
        if first > last {
            return Err(OutputError::Aggregate);
        }
        (Some(first), Some(last))
    } else {
        (None, None)
    };
    Ok(Aggregate {
        kind: metric,
        value,
        first_seen_micros: first_seen.map(|t| if nanos { t.div_euclid(1000) } else { t }),
        last_seen_micros: last_seen.map(|t| if nanos { t.div_euclid(1000) } else { t }),
        first_seen_nanos: first_seen.filter(|_| nanos),
        last_seen_nanos: last_seen.filter(|_| nanos),
    })
}

fn event_metric_index(schema: &Schema) -> Result<usize, OutputError> {
    let (index, field) = unique_field(schema, "correlation_value")?;
    if field.data_type() != &DataType::Float64 {
        return Err(AlertError::FieldType.into());
    }
    Ok(index)
}
fn read_event_aggregate(
    batch: &RecordBatch,
    row: usize,
    metric: CorrelationType,
) -> Result<Aggregate, OutputError> {
    let index = event_metric_index(&batch.schema())?;
    let column = batch.columns().get(index).ok_or(AlertError::MissingField)?;
    if row >= column.len() {
        return Err(AlertError::Bounds.into());
    }
    if column.is_null(row) {
        return Err(AlertError::NullField.into());
    }
    let value = column
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or(AlertError::FieldType)?
        .value(row);
    let value = if value.is_nan() {
        Number::Special(NonFinite::NaN)
    } else if value == f64::INFINITY {
        Number::Special(NonFinite::PositiveInfinity)
    } else if value == f64::NEG_INFINITY {
        Number::Special(NonFinite::NegativeInfinity)
    } else {
        Number::Scalar(value)
    };
    Ok(Aggregate {
        kind: metric,
        value,
        first_seen_micros: None,
        last_seen_micros: None,
        first_seen_nanos: None,
        last_seen_nanos: None,
    })
}
