//! Bounded sharing of canonical source scans before host authorization.
mod correlation;
pub(crate) use correlation::CorrelationPlan;
pub use correlation::{PreparedScan, plan_scans, prepare_catalog};

/// Shared detection or fixed-window correlation request.
pub type PreparedRuleBatch = PreparedDetectionBatch;
pub type ApprovedRuleBatch = ApprovedDetectionBatch;
use std::{collections::BTreeMap, fmt::Write, sync::Arc};

use antalya_rs::{AuthorizationContext, Endpoint, Parameter};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{ApprovedSelect, DistinctMode, PreparedSelect, alerts::HitProfile, deployment};

use rsigma_convert::backends::clickhouse::JsonBindings;

pub(crate) const DETECTION_HEAD: &str = "SELECT * FROM __rsigma_input WHERE ";
const MAX_RULES: usize = 64;
const MAX_SQL: usize = 1_048_576;
pub(crate) const RULE_COLUMN: &str = "__rsigma_batch_rule";

#[derive(Debug, Clone, Copy)]
pub struct BatchLimits {
    pub max_rules: usize,
    pub max_query_bytes: usize,
}
impl Default for BatchLimits {
    fn default() -> Self {
        Self {
            max_rules: 16,
            max_query_bytes: MAX_SQL,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BatchError {
    #[error("rule batch exceeds its preparation limits")]
    Limit,
    #[error("rule batch contains a duplicate rule identity")]
    DuplicateRule,
    #[error("rule batch members have incompatible execution contexts")]
    Incompatible,
    #[error("query is outside the supported shared scan profile")]
    Unsupported,
    #[error("rule batch allocation failed")]
    Allocation(#[source] std::collections::TryReserveError),
    #[error("rule batch identity encoding failed")]
    Encoding(#[from] std::fmt::Error),
    #[error("correlation batch rendering failed")]
    Correlation(#[from] rsigma_convert::backends::clickhouse::SharedCorrelationError),
    #[error("catalogue deployment preparation failed")]
    Deployment(#[from] deployment::DeploymentError),
    #[error("rule batch preparation failed")]
    Preparation(#[from] crate::Error),
}

/// Offsets are captured while renderer output and the source wrapper are separate.
/// SQL-looking rule literals and physical identifiers never influence extraction.
pub(crate) struct DetectionPlan {
    source_end: usize,
    predicate_start: usize,
    predicate_end: usize,
    json_value_ranges: Vec<std::ops::Range<usize>>,
}
impl DetectionPlan {
    pub(crate) fn capture(
        prefix: &str,
        rendered: &str,
        ranges: Vec<std::ops::Range<usize>>,
    ) -> Option<Self> {
        let source = prefix.strip_suffix("SELECT * FROM (")?;
        let head = DETECTION_HEAD;
        rendered.strip_prefix(head)?;
        Some(Self {
            json_value_ranges: ranges
                .into_iter()
                .filter(|range| range.start >= head.len() && range.end <= rendered.len())
                .map(|range| range.start - head.len()..range.end - head.len())
                .collect(),
            source_end: source.len(),
            predicate_start: prefix.len().checked_add(head.len())?,
            predicate_end: prefix.len().checked_add(rendered.len())?,
        })
    }
    fn source<'a>(&self, sql: &'a str) -> Result<&'a str, BatchError> {
        sql.get(..self.source_end).ok_or(BatchError::Unsupported)
    }
    fn emit_filter<'a>(&self, sql: &'a str) -> Result<&'a str, BatchError> {
        sql.get(self.predicate_end..)
            .and_then(|tail| tail.strip_prefix(')'))
            .ok_or(BatchError::Unsupported)
    }
    fn predicate<'a>(&self, sql: &'a str) -> Result<&'a str, BatchError> {
        sql.get(self.predicate_start..self.predicate_end)
            .ok_or(BatchError::Unsupported)
    }
}

/// Rule provenance retained independently of the shared physical request.
pub struct DetectionMember {
    pub(crate) distinct_mode: DistinctMode,
    pub(crate) rule_id: String,
    pub(crate) profile: HitProfile,
    pub(crate) deployment: Option<Arc<deployment::Binding>>,
}
impl DetectionMember {
    pub fn distinct_mode(&self) -> DistinctMode {
        self.distinct_mode
    }
    pub fn rule_id(&self) -> &str {
        &self.rule_id
    }
    pub fn hit_profile(&self) -> &HitProfile {
        &self.profile
    }
    pub fn deployment_revision(&self) -> Option<&str> {
        self.deployment
            .as_ref()
            .map(|binding| binding.revision.as_str())
    }
}

pub struct PreparedDetectionBatch {
    inner: PreparedSelect,
    members: Arc<[DetectionMember]>,
}
pub struct ApprovedDetectionBatch {
    pub(crate) inner: ApprovedSelect,
    pub(crate) members: Arc<[DetectionMember]>,
}

fn append(sql: &mut String, value: &str, limit: usize) -> Result<(), BatchError> {
    if sql
        .len()
        .checked_add(value.len())
        .ok_or(BatchError::Limit)?
        > limit
    {
        return Err(BatchError::Limit);
    }
    sql.try_reserve(value.len())
        .map_err(BatchError::Allocation)?;
    sql.push_str(value);
    Ok(())
}

fn detection_filter(drafts: &[PreparedSelect], limit: usize) -> Result<String, BatchError> {
    let parts = drafts
        .iter()
        .map(|draft| {
            let plan = draft
                .detection_plan
                .as_ref()
                .ok_or(BatchError::Unsupported)?;
            Ok((
                plan.predicate(&draft.sql)?,
                plan.json_value_ranges.as_slice(),
            ))
        })
        .collect::<Result<Vec<_>, BatchError>>()?;
    if parts.iter().any(|(_, ranges)| !ranges.is_empty()) {
        let mut bindings = JsonBindings::default();
        let short = parts
            .iter()
            .map(|(sql, ranges)| bindings.replace(sql, ranges))
            .collect::<Option<Vec<_>>>();
        if let Some(predicates) = short {
            let body = batch_filter(predicates.iter().map(String::as_str), limit)?;
            if let Some(bound) = bindings.finish(&body, limit) {
                return Ok(bound);
            }
        }
    }
    batch_filter(parts.into_iter().map(|(sql, _)| sql), limit)
}

fn batch_filter<'a>(
    predicates: impl Iterator<Item = &'a str>,
    limit: usize,
) -> Result<String, BatchError> {
    let mut body = String::new();
    append(
        &mut body,
        "arrayFilter(__rsigma_batch_predicate -> tupleElement(__rsigma_batch_predicate, 2), [",
        limit,
    )?;
    for (ordinal, predicate) in predicates.enumerate() {
        if ordinal != 0 {
            append(&mut body, ", ", limit)?;
        }
        append(&mut body, &format!("(toUInt16({ordinal}), ifNull(("), limit)?;
        append(&mut body, predicate, limit)?;
        append(&mut body, "), 0))", limit)?;
    }
    append(&mut body, "])", limit)?;
    Ok(body)
}

impl PreparedDetectionBatch {
    /// Consume unapproved drafts. Unsupported or incompatible members are refused,
    /// never dropped; callers can prepare and execute them individually instead.
    pub fn new(mut drafts: Vec<PreparedSelect>, limits: BatchLimits) -> Result<Self, BatchError> {
        if !(2..=MAX_RULES).contains(&limits.max_rules)
            || !(1..=MAX_SQL).contains(&limits.max_query_bytes)
            || !(2..=limits.max_rules).contains(&drafts.len())
        {
            return Err(BatchError::Limit);
        }
        drafts.sort_by(|a, b| a.rule_id.cmp(&b.rule_id));
        if drafts
            .windows(2)
            .any(|pair| pair[0].rule_id == pair[1].rule_id)
        {
            return Err(BatchError::DuplicateRule);
        }
        let first = drafts.first().ok_or(BatchError::Limit)?;
        let source = first.source.as_ref().ok_or(BatchError::Unsupported)?;
        let plan = first
            .detection_plan
            .as_ref()
            .ok_or(BatchError::Unsupported)?;
        let prefix = plan.source(&first.sql)?;
        let emit_filter = plan.emit_filter(&first.sql)?;
        let mut limit = limits.max_query_bytes;
        for draft in &drafts {
            if draft.rule_id.is_empty()
                || draft.rule_id.len() > 256
                || draft.rule_id.chars().any(char::is_control)
                || draft.distinct_mode != DistinctMode::Exact
                || draft.confirmation_of.is_some()
                || draft.original_event_column.is_some()
                || !matches!(draft.profile, Some(HitProfile::Detection { .. }))
            {
                return Err(BatchError::Unsupported);
            }
            let current = draft.source.as_ref().ok_or(BatchError::Unsupported)?;
            let fragment = draft
                .detection_plan
                .as_ref()
                .ok_or(BatchError::Unsupported)?;
            let same_deployment_scope = match (&first.deployment, &draft.deployment) {
                (None, None) => true,
                (Some(a), Some(b)) => a.tenant == b.tenant && a.stream == b.stream,
                _ => false,
            };
            if !current.shares_identity_proof(source)
                || current.id != source.id
                || current.manifest != source.manifest
                || current.window != source.window
                || current.tenant != source.tenant
                || draft.evaluation_time_micros != first.evaluation_time_micros
                || draft.evaluation_time_nanos != first.evaluation_time_nanos
                || draft.parameters != first.parameters
                || draft.settings != first.settings
                || draft.database != first.database
                || draft.profile != first.profile
                || fragment.source(&draft.sql)? != prefix
                || fragment.emit_filter(&draft.sql)? != emit_filter
                || !same_deployment_scope
                || draft.registry != first.registry
            {
                return Err(BatchError::Incompatible);
            }
            limit = limit.min(crate::effective_query_limit(
                &draft.settings,
                limits.max_query_bytes,
            )?);
        }
        let mut sql = String::new();
        append(&mut sql, prefix, limit)?;
        append(
            &mut sql,
            "SELECT __rsigma_input.*, tupleElement(__rsigma_batch_hit, 1) AS ",
            limit,
        )?;
        append(&mut sql, RULE_COLUMN, limit)?;
        append(&mut sql, " FROM __rsigma_input ARRAY JOIN ", limit)?;
        let filter = detection_filter(&drafts, limit)?;
        append(&mut sql, &filter, limit)?;
        append(&mut sql, " AS __rsigma_batch_hit", limit)?;
        append(&mut sql, emit_filter, limit)?;
        Self::assemble(drafts, sql)
    }
    fn assemble(mut drafts: Vec<PreparedSelect>, sql: String) -> Result<Self, BatchError> {
        crate::statement::validate(&sql)?;
        let mut members = Vec::new();
        members
            .try_reserve_exact(drafts.len())
            .map_err(BatchError::Allocation)?;
        for draft in &mut drafts {
            members.push(DetectionMember {
                distinct_mode: draft.distinct_mode,
                rule_id: std::mem::take(&mut draft.rule_id),
                profile: draft.profile.take().ok_or(BatchError::Unsupported)?,
                deployment: draft.deployment.take(),
            });
        }
        #[derive(Serialize)]
        struct Identity<'a> {
            rule: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            distinct_mode: Option<DistinctMode>,
            profile: &'a HitProfile,
            deployment: Option<(&'a str, &'a str, &'a str)>,
        }
        let mut hash = Sha256::new();
        hash.update(b"rsigma-detection-batch-v1");
        for member in &members {
            let encoded = serde_json::to_vec(&Identity {
                rule: &member.rule_id,
                distinct_mode: (!member.distinct_mode.is_exact()).then_some(member.distinct_mode),
                profile: &member.profile,
                deployment: member
                    .deployment
                    .as_ref()
                    .map(|d| (d.tenant.as_str(), d.stream.as_str(), d.revision.as_str())),
            })
            .map_err(crate::Error::Serialization)?;
            hash.update(
                u64::try_from(encoded.len())
                    .map_err(|_| BatchError::Limit)?
                    .to_be_bytes(),
            );
            hash.update(encoded);
        }
        let mut inner = drafts.into_iter().next().ok_or(BatchError::Limit)?;
        inner.sql = sql;
        let mut identity = String::from("rsigma-batch-");
        for byte in hash.finalize() {
            write!(&mut identity, "{byte:02x}")?;
        }
        inner.rule_id = identity;
        inner.query_id = uuid::Uuid::new_v4().to_string();
        inner.detection_plan = None;
        inner.correlation_plan = None;
        Ok(Self {
            inner,
            members: members.into(),
        })
    }
    pub fn sql(&self) -> &str {
        self.inner.sql()
    }
    pub fn settings(&self) -> &BTreeMap<String, String> {
        self.inner.settings()
    }
    pub fn parameters(&self) -> &BTreeMap<String, Parameter> {
        self.inner.parameters()
    }
    pub fn source_manifest(&self) -> Option<&serde_json::Value> {
        self.inner.source_manifest()
    }
    pub fn members(&self) -> &[DetectionMember] {
        &self.members
    }
    pub fn authorize(
        self,
        endpoint: Endpoint,
        authorization: AuthorizationContext,
    ) -> Result<ApprovedDetectionBatch, BatchError> {
        Ok(ApprovedDetectionBatch {
            inner: self.inner.authorize(endpoint, authorization)?,
            members: self.members,
        })
    }
}
impl ApprovedDetectionBatch {
    pub fn fingerprint(&self) -> &[u8; 32] {
        self.inner.fingerprint()
    }
    pub fn query_id(&self) -> &str {
        self.inner.query_id()
    }
    pub fn receipt_id(&self) -> &str {
        self.inner.receipt_id()
    }
    pub fn members(&self) -> &[DetectionMember] {
        &self.members
    }
}

#[cfg(test)]
#[path = "batch/shared_json_tests.rs"]
mod shared_json_tests;
