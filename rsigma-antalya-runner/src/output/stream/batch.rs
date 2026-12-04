use super::*;
use crate::{alerts, batch::RULE_COLUMN};
use arrow_array::UInt16Array;

impl BatchMatchRun {
    pub fn decode<'a>(
        &'a self,
        result: &'a VerifiedResult,
        retained: &RecoveryReceipt,
    ) -> Result<BatchOccurrenceCursor<'a>, OutputError> {
        let actual = result.recovery_receipt();
        if !result.is_detection_batch()
            || result.fingerprint() != &self.fingerprint
            || result.rule_id() != self.transport_id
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
        let schema = result.schema().ok_or(AlertError::MissingSchema)?;
        let (tag, field) = unique_field(schema, RULE_COLUMN)?;
        if field.data_type() != &DataType::UInt16 {
            return Err(AlertError::FieldType.into());
        }
        for member in &self.members {
            alerts::validate_schema_unit(schema, &member.profile, member.scope.is_nanoseconds())?;
            if let Some(metric) = member.metric {
                validate_metric(schema, metric, member.scope.is_nanoseconds())?;
                Contributions::validate_schema(schema)?;
            }
            super::super::display::validate(schema, member.display.mode)?;
        }
        let mut counts = Vec::new();
        counts.try_reserve_exact(self.members.len())?;
        counts.resize(self.members.len(), Counts::default());
        Ok(BatchOccurrenceCursor {
            run: self,
            result,
            tag,
            batch: 0,
            row: 0,
            exhausted: false,
            failed: false,
            counts,
        })
    }
}
#[derive(Clone, Default)]
struct Counts {
    rows: u64,
    matches: u64,
}

/// Borrows the sole accounted Arrow owner. No per-member buffer copies escape it.
pub struct BatchOccurrenceCursor<'a> {
    run: &'a BatchMatchRun,
    result: &'a VerifiedResult,
    tag: usize,
    batch: usize,
    row: usize,
    exhausted: bool,
    failed: bool,
    counts: Vec<Counts>,
}
impl<'a> BatchOccurrenceCursor<'a> {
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
        while let Some(batch) = self.result.batches().get(self.batch) {
            if self.row == batch.num_rows() {
                self.batch = self.batch.checked_add(1).ok_or(OutputError::Limit)?;
                self.row = 0;
                continue;
            }
            let row = self.row;
            self.row = self.row.checked_add(1).ok_or(OutputError::Limit)?;
            let tag = batch
                .columns()
                .get(self.tag)
                .ok_or(AlertError::MissingField)?
                .as_any()
                .downcast_ref::<UInt16Array>()
                .ok_or(AlertError::FieldType)?;
            if row >= tag.len() {
                return Err(AlertError::Bounds.into());
            }
            if tag.is_null(row) {
                return Err(AlertError::NullField.into());
            }
            let index = usize::from(tag.value(row));
            let run = self.run.members.get(index).ok_or(OutputError::Context)?;
            let count = self.counts.get_mut(index).ok_or(OutputError::Context)?;
            count.rows = count.rows.checked_add(1).ok_or(OutputError::Limit)?;
            if let Some(hit) = alerts::decode_row(batch, row, &run.profile, &run.scope)? {
                let id = run.occurrence_id(&hit.identity)?;
                let aggregate = run
                    .metric
                    .map(|metric| read_aggregate(batch, row, metric, run.scope.is_nanoseconds()))
                    .transpose()?;
                let contributions = run
                    .metric
                    .map(|_| Contributions::read(batch, row))
                    .transpose()?;
                count.matches = count.matches.checked_add(1).ok_or(OutputError::Limit)?;
                return Ok(Some(OccurrenceDraft {
                    run,
                    hit,
                    id,
                    aggregate,
                    contributions,
                    display: None,
                }));
            }
        }
        self.exhausted = true;
        Ok(None)
    }
    /// No member completes until the entire result was decoded successfully.
    /// LO still owns retention, downstream acceptance and progress advancement.
    pub fn completion(&self) -> Result<BatchOutputCompletion<'a>, OutputError> {
        if self.failed || !self.exhausted {
            return Err(OutputError::Incomplete);
        }
        let receipt = self.result.recovery_receipt();
        let mut members = Vec::new();
        members.try_reserve_exact(self.run.members.len())?;
        for (run, count) in self.run.members.iter().zip(&self.counts) {
            members.push(OutputCompletion {
                version: 1,
                logical_run: run.scope.run_id(),
                tenant: run.scope.tenant(),
                intent_digest: run.intent_digest()?,
                query_id: receipt.query_id(),
                marker: receipt.marker(),
                endpoint: receipt.endpoint(),
                principal: receipt.principal(),
                matches: count.matches,
                result_rows: count.rows,
            });
        }
        Ok(BatchOutputCompletion {
            version: 1,
            logical_run: &self.run.logical_run,
            intent_digest: self.run.intent_digest()?,
            result_rows: self.result.rows(),
            members,
        })
    }
}
#[derive(Serialize)]
pub struct BatchOutputCompletion<'a> {
    version: u8,
    logical_run: &'a str,
    intent_digest: [u8; 32],
    result_rows: u64,
    members: Vec<OutputCompletion<'a>>,
}
impl<'a> BatchOutputCompletion<'a> {
    pub fn members(&self) -> impl ExactSizeIterator<Item = &OutputCompletion<'a>> {
        self.members.iter()
    }
}
